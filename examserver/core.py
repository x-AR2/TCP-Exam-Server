"""Request handling shared by every server model (threaded, asyncio, ...).

The servers only do network I/O (accepting, reading frames, writing replies, timeouts).
All exam rules live here, so both servers behave identically and can be compared fairly.

process() returns either a reply dict, or a Pending object when the reply must wait for the
durable commit. The server waits on pending.future (blocking or awaiting) and then calls
pending.finish(result, exception) to get the reply dict. Replies are built only after the commit.
"""

import random
import time

from .protocol import REQUEST_TYPES
from .session import STUDENT_RE


class Pending:
    __slots__ = ("future", "finish")

    def __init__(self, future, finish):
        self.future = future
        self.finish = finish


class ConnState:
    """What the service needs to know about one connection."""

    __slots__ = ("ip", "session", "closer", "ip_held")

    def __init__(self, ip, closer):
        self.ip = ip
        self.session = None
        self.closer = closer
        self.ip_held = True          # holds a pre-login per-IP slot until login succeeds


def build_paper(cfg):
    rng = random.Random(42)
    words = ("network transport segment window congestion handshake queue buffer latency "
             "throughput retransmit timeout acknowledgement protocol socket packet").split()
    per_q = max(40, cfg.paper_kb * 1024 // max(1, cfg.n_questions) - 60)
    questions = []
    for qid in range(cfg.n_questions):
        text = []
        n = 0
        while n < per_q:
            w = rng.choice(words)
            text.append(w)
            n += len(w) + 1
        questions.append({"qid": qid, "text": " ".join(text), "options": ["A", "B", "C", "D"]})
    return {"title": "Computer Networks Mid-term", "questions": questions}


def _is_int(v, lo):
    return isinstance(v, int) and not isinstance(v, bool) and v >= lo


class ExamService:
    def __init__(self, cfg, store, sessions, gate, ips, metrics):
        self.cfg = cfg
        self.store = store
        self.sessions = sessions
        self.gate = gate
        self.ips = ips
        self.metrics = metrics
        # The deadline is stored in the database, so a restarted server keeps the same deadline.
        self.exam_end = float(store.set_meta_if_absent("exam_end", repr(time.time() + cfg.exam_duration)))
        self.paper = build_paper(cfg)
        metrics.gauge("connections", lambda: gate.conns)
        metrics.gauge("inflight", gate.total_inflight)
        metrics.gauge("store_queue", store.queue_length)
        metrics.gauge("sessions", sessions.count)
        metrics.gauge("tracked_ips", ips.tracked_ips)

    # ------------------------------------------------------------------ clock
    def remaining(self):
        return max(0.0, self.exam_end - time.time())

    def closed(self):
        return time.time() > self.exam_end + self.cfg.grace

    # ------------------------------------------------------------------ reply builders
    def reply(self, msg, **extra):
        r = {"type": "ACK", "req": msg.get("type"), "ok": True,
             "remaining": round(self.remaining(), 3)}
        if _is_int(msg.get("seq"), 0):
            r["seq"] = msg["seq"]
        r.update(extra)
        return r

    def err(self, msg, code, text="", **extra):
        self.metrics.inc("err_" + code)
        r = {"type": "ERR", "req": msg.get("type") if msg else None, "code": code, "msg": text,
             "remaining": round(self.remaining(), 3)}
        if msg and _is_int(msg.get("seq"), 0):
            r["seq"] = msg["seq"]
        r.update(extra)
        return r

    def busy(self, msg, reason, retry_ms=None):
        self.metrics.inc("busy_" + reason)
        return {"type": "BUSY", "req": msg.get("type") if msg else None, "reason": reason,
                "retry_after_ms": retry_ms or self.cfg.busy_retry_ms,
                "remaining": round(self.remaining(), 3)}

    # ------------------------------------------------------------------ helpers for servers
    @staticmethod
    def gate_kind(msg):
        return "paper" if msg.get("type") == "GET_PAPER" else "req"

    def release_ip(self, conn):
        if conn.ip_held:
            conn.ip_held = False
            self.ips.release(conn.ip)

    def setup_cost(self):
        """Artificial per-connection CPU cost, used only to make accept-queue effects visible."""
        ms = self.cfg.conn_setup_cost_ms
        if ms > 0:
            end = time.perf_counter() + ms / 1000.0
            while time.perf_counter() < end:
                pass

    def record(self, msg_type, seconds):
        self.metrics.observe("lat_" + str(msg_type), seconds)

    # ------------------------------------------------------------------ the rules
    def process(self, conn, msg):
        t = msg.get("type")
        if t not in REQUEST_TYPES:
            return self.err(msg, "BAD_TYPE", "unknown request type")
        if t == "LOGIN":
            sid = msg.get("student_id")
            if not isinstance(sid, str) or not STUDENT_RE.match(sid):
                return self.err(msg, "BAD_REQUEST", "bad student_id")
            if conn.session is not None and conn.session.student_id != sid:
                return self.err(msg, "BAD_REQUEST", "connection already bound to another student")
            s, fut = self.sessions.login(sid)
            return self._bind(conn, msg, s, fut)
        if t == "RESUME":
            tok = msg.get("token")
            s = self.sessions.by_token(tok) if isinstance(tok, str) else None
            if s is None:
                return self.err(msg, "BAD_TOKEN", "unknown session token")
            if conn.session is not None and conn.session is not s:
                return self.err(msg, "BAD_REQUEST", "connection already bound to another session")
            return self._bind(conn, msg, s, s.ready)

        s = conn.session
        if s is None:
            return self.err(msg, "NOT_LOGGED_IN", "send LOGIN or RESUME first")
        if not s.bucket.allow():
            self.metrics.inc("rate_limited")
            return self.err(msg, "RATE_LIMITED", "too many requests for this session",
                            retry_after_ms=int(max(s.bucket.retry_after(), 0.05) * 1000))
        if t == "HEARTBEAT":
            return self.reply(msg, submitted=s.submitted)
        if t == "GET_PAPER":
            return self.reply(msg, paper=self.paper)
        if t == "SAVE":
            return self._save(s, msg)
        return self._submit(s, msg)               # SUBMIT

    # LOGIN / RESUME share the same binding step
    def _bind(self, conn, msg, s, fut):
        def finish(result, exc):
            if exc is not None:
                self.sessions.discard(s)
                self.metrics.inc("store_errors")
                return self.err(msg, "STORE_ERROR", "could not store session, retry")
            self.sessions.mark_durable(s)
            prev = self.sessions.attach(s, conn.closer)
            conn.session = s
            self.release_ip(conn)        # NAT: the per-IP cap only covers connections not yet logged in
            if prev is not None and prev is not conn.closer:
                self.metrics.inc("session_takeover")
                try:
                    prev()                        # close the old (possibly half-open) connection
                except Exception:
                    pass
            return self.reply(msg, token=s.token, saved_seqs=sorted(s.saves),
                              last_seq=s.last_seq(), submitted=s.submitted)

        if fut is None or (fut.done() and not fut.cancelled() and fut.exception() is None):
            return finish(None, None)
        return Pending(fut, finish)

    def _save(self, s, msg):
        seq, qid, ans = msg.get("seq"), msg.get("qid"), msg.get("answer")
        if not (_is_int(seq, 1) and _is_int(qid, 0) and qid < self.cfg.n_questions
                and isinstance(ans, str) and len(ans) <= 4096):
            return self.err(msg, "BAD_REQUEST", "SAVE needs seq>=1, valid qid, answer<=4096 chars")
        if seq in s.saves:                        # already committed: a retry after a lost ACK
            self.metrics.inc("dup_saves")
            return self.reply(msg, dup=True)
        if s.submitted:
            return self.err(msg, "ALREADY_SUBMITTED", "exam already submitted")
        if self.closed():
            return self.err(msg, "EXAM_CLOSED", "deadline passed")
        fut = self.store.put_save(s.student_id, seq, qid, ans)

        def finish(res, exc):
            if exc is not None:
                self.metrics.inc("store_errors")
                return self.err(msg, "STORE_ERROR", "could not store answer, retry")
            if res.get("rejected"):
                s.submitted = True
                return self.err(msg, "ALREADY_SUBMITTED", "exam already submitted")
            s.saves[seq] = qid
            self.metrics.inc("dup_saves" if res["dup"] else "saves")
            return self.reply(msg, dup=res["dup"])

        return Pending(fut, finish)

    def _submit(self, s, msg):
        seq = msg.get("seq")
        if not _is_int(seq, 1):
            return self.err(msg, "BAD_REQUEST", "SUBMIT needs seq>=1")
        if s.submitted:
            self.metrics.inc("dup_submits")
            return self.reply(msg, dup=True, final=True)
        if self.closed():
            return self.err(msg, "EXAM_CLOSED", "deadline passed")
        fut = self.store.put_submit(s.student_id, seq)

        def finish(res, exc):
            if exc is not None:
                self.metrics.inc("store_errors")
                return self.err(msg, "STORE_ERROR", "could not store submission, retry")
            s.submitted = True
            s.submit_seq = seq
            self.metrics.inc("dup_submits" if res["dup"] else "submits")
            return self.reply(msg, dup=res["dup"], final=True)

        return Pending(fut, finish)
