"""One simulated student: login, paper, auto-save, heartbeat, disconnects, deadline submit."""
import asyncio
import random
import socket
import time

from examserver import protocol as p


class Stats:
    def __init__(self):
        self.lat = []          # (student_id, request type, seconds including retries)
        self.setup = []        # TCP connect() durations
        self.ledger = {}       # student_id -> {"saves": {seq: [qid, answer]}, "submit": seq or None}
        self.count = {}

    def inc(self, k, n=1):
        self.count[k] = self.count.get(k, 0) + n


class Student:
    def __init__(self, sid, a, st, ip, rng):
        self.sid, self.a, self.st, self.ip, self.rng = sid, a, st, ip, rng
        self.r = self.w = None
        self.token = None
        self.seq = 0
        self.remaining = None
        self.lock = asyncio.Lock()
        self.led = st.ledger[sid] = {"saves": {}, "submit": None}

    # ------------------------------------------------------------- connection
    def drop(self):
        """Abrupt close (no goodbye)."""
        if self.w:
            self.w.transport.abort()
        self.r = self.w = None

    async def finish_close(self):
        """Let the server close first (when it is meant to), so TIME_WAIT stays on the server."""
        if self.r and self.a.closer == "server":
            try:
                await asyncio.wait_for(self.r.read(), 3)
            except (OSError, asyncio.TimeoutError):
                pass
        self.close()

    def close(self):
        if self.w:
            self.w.close()
        self.r = self.w = None

    async def _open(self):
        t0 = time.monotonic()
        self.r, self.w = await asyncio.wait_for(asyncio.open_connection(
            self.a.host, self.a.port, local_addr=(self.ip, 0) if self.ip else None),
            self.a.connect_timeout)
        self.st.setup.append(time.monotonic() - t0)
        self.st.inc("connects")
        self.w.get_extra_info("socket").setsockopt(
            socket.IPPROTO_TCP, socket.TCP_NODELAY, 0 if self.a.nagle else 1)

    async def _exchange(self, msg):
        self.w.write(p.encode(msg))
        await asyncio.wait_for(self.w.drain(), self.a.timeout)
        reply = await asyncio.wait_for(p.read_frame(self.r, frame_timeout=self.a.timeout),
                                       self.a.timeout)
        rem = reply.get("remaining")
        if rem is not None:
            if self.remaining is not None and rem > self.remaining + 1.0:
                self.st.inc("timer_inconsistent")
            self.remaining = rem
        return reply

    # ------------------------------------------------------------- reliable request
    async def request(self, msg):
        """Send until a final ACK/ERR arrives. Retries re-send the SAME seq (idempotent)."""
        async with self.lock:
            t0 = time.monotonic()
            delay = 0.2
            for _ in range(self.a.max_tries):
                wait = None
                try:
                    reply = None
                    if self.w is None:
                        await self._open()
                        first = ({"type": "RESUME", "token": self.token} if self.token
                                 else {"type": "LOGIN", "student_id": self.sid})
                        r = await self._exchange(first)
                        if r["type"] == "ACK":
                            if self.token:
                                self.st.inc("resumes")
                            self.token = r["token"]
                            if msg["type"] == "LOGIN":
                                reply = r
                        else:
                            reply = r
                    if reply is None:
                        out = dict(msg)
                        if self.a.per_request and self.a.closer == "server":
                            out["bye"] = True
                        reply = await self._exchange(out)
                    if reply["type"] == "ACK":
                        self.st.lat.append((self.sid, msg["type"], time.monotonic() - t0))
                        if self.a.per_request:
                            await self.finish_close()
                        return reply
                    if reply["type"] == "BUSY":
                        self.st.inc("busy_" + reply.get("reason", "?"))
                        wait = reply.get("retry_after_ms", 1000) / 1000.0
                        self.drop()
                    elif reply.get("code") in ("RATE_LIMITED", "STORE_ERROR"):
                        wait = reply.get("retry_after_ms", 500) / 1000.0
                    else:
                        self.st.inc("err_" + str(reply.get("code")))
                        return reply
                except (OSError, asyncio.TimeoutError, p.ConnectionClosed,
                        p.IdleTimeout, p.FrameTimeout, p.ProtocolError) as exc:
                    self.st.inc("neterr_" + type(exc).__name__)
                    self.drop()
                self.st.inc("retries")
                # exponential backoff with jitter (avoids reconnection storms)
                if self.a.no_backoff:
                    await asyncio.sleep(0.05)
                else:
                    await asyncio.sleep((wait or 0) + self.rng.uniform(0, delay))
                    delay = min(delay * 2, 8.0)
            self.st.inc("gave_up_" + msg["type"])
            return None

    # ------------------------------------------------------------- behaviour
    async def save(self):
        self.seq += 1
        seq, qid = self.seq, self.rng.randrange(self.a.n_questions)
        ans = self.rng.choice("ABCD")
        r = await self.request({"type": "SAVE", "seq": seq, "qid": qid, "answer": ans})
        if r and r["type"] == "ACK":
            self.led["saves"][seq] = [qid, ans]

    async def lose_ack(self):
        """Send a SAVE, cut the link before the ACK, then retry the same seq."""
        self.seq += 1
        msg = {"type": "SAVE", "seq": self.seq, "qid": self.rng.randrange(self.a.n_questions),
               "answer": self.rng.choice("ABCD")}
        async with self.lock:
            if self.w:
                try:
                    self.w.write(p.encode(msg))
                    await self.w.drain()
                    await asyncio.sleep(0.05)
                except OSError:
                    pass
                self.drop()
        self.st.inc("forced_disconnects")
        await asyncio.sleep(self.rng.uniform(0.5, self.a.offline_max))
        r = await self.request(msg)
        if r and r["type"] == "ACK":
            self.led["saves"][msg["seq"]] = [msg["qid"], msg["answer"]]

    async def run(self):
        a, rng = self.a, self.rng
        await asyncio.sleep(rng.uniform(0, a.arrival))
        r = await self.request({"type": "LOGIN", "student_id": self.sid})
        if not r or r["type"] != "ACK":
            self.st.inc("login_failed")
            return
        await self.request({"type": "GET_PAPER"})
        now = time.monotonic()
        end = now + (self.remaining or 0)
        submit_at = max(now, end - rng.uniform(1.0, 1.0 + a.spike))
        drops = []
        if rng.random() < a.flaky:
            drops = sorted(rng.uniform(now, max(now, submit_at - a.offline_max - 2))
                           for _ in range(rng.randint(1, 3)))
        next_save = now + rng.uniform(0, a.save_interval)
        next_hb = now + rng.uniform(0, a.hb_interval)
        while True:
            now = time.monotonic()
            when = min([next_save, next_hb, submit_at] + drops[:1])
            await asyncio.sleep(max(0, when - now))
            if when == submit_at:
                break
            if drops and when == drops[0]:
                drops.pop(0)
                await self.lose_ack()
            elif when == next_save:
                await self.save()
                next_save = time.monotonic() + a.save_interval * rng.uniform(0.8, 1.2)
            else:
                await self.request({"type": "HEARTBEAT"})
                next_hb = time.monotonic() + a.hb_interval
        self.seq += 1
        r = await self.request({"type": "SUBMIT", "seq": self.seq})
        if r and r["type"] == "ACK":
            self.led["submit"] = self.seq
        else:
            self.st.inc("submit_failed")
        await self.finish_close()


async def slow_client(a, st, stop):
    """Holds a connection open by trickling one byte of a LOGIN frame (tests read timeouts)."""
    frame = p.encode({"type": "LOGIN", "student_id": "slow" + "x" * 20})
    while not stop.is_set():
        eof = None
        try:
            r, w = await asyncio.wait_for(asyncio.open_connection(
                a.host, a.port, local_addr=(a.slow_ip, 0) if a.slow_ip else None), 5)
            st.inc("slow_opened")
            eof = asyncio.ensure_future(r.read())
            for b in frame:
                w.write(bytes([b]))
                await w.drain()
                done, _ = await asyncio.wait([eof], timeout=a.slow_byte_interval)
                if done or stop.is_set():
                    break
            st.inc("slow_closed_by_server" if eof.done() else "slow_ended")
            eof.cancel()
            w.close()
        except (OSError, asyncio.TimeoutError):
            st.inc("slow_failed")
            await asyncio.sleep(1)
