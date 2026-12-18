"""Sessions, resume and idempotency tracking (requirement F3, F4).

Memory state is rebuilt from the database at start-up, so RESUME works after a crash.
All durable writes go through the Store; the memory copy is only updated after the commit.
"""

import re
import secrets
import threading
import time

from .limits import TokenBucket

STUDENT_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


class Session:
    __slots__ = ("student_id", "token", "created", "saves", "submitted", "submit_seq",
                 "bucket", "closer", "ready")

    def __init__(self, student_id, token, created, bucket):
        self.student_id = student_id
        self.token = token
        self.created = created
        self.saves = {}            # seq -> qid, only seqs that are COMMITTED
        self.submitted = False
        self.submit_seq = None
        self.bucket = bucket
        self.closer = None         # function that closes the connection currently bound to this session
        self.ready = None          # Future of the durable session creation (None when already durable)

    def last_seq(self):
        return max(self.saves) if self.saves else 0


class SessionManager:
    def __init__(self, store, cfg):
        self.store = store
        self.cfg = cfg
        self._lock = threading.Lock()
        self._by_student = {}
        self._by_token = {}

    def _new_bucket(self):
        return TokenBucket(self.cfg.sess_rate, self.cfg.sess_burst)

    def load(self):
        """Rebuild memory from disk after (re)start."""
        sessions, saves, submits = self.store.load_all()
        with self._lock:
            for student_id, token, created in sessions:
                s = Session(student_id, token, created, self._new_bucket())
                self._by_student[student_id] = s
                self._by_token[token] = s
            for student_id, seq, qid in saves:
                s = self._by_student.get(student_id)
                if s:
                    s.saves[seq] = qid
            for student_id, seq in submits:
                s = self._by_student.get(student_id)
                if s:
                    s.submitted = True
                    s.submit_seq = seq
        return len(sessions)

    def count(self):
        with self._lock:
            return len(self._by_student)

    def login(self, student_id):
        """Returns (session, future). The caller must wait for the future (if not None)
        before telling the client the token, so the token is durable first."""
        with self._lock:
            s = self._by_student.get(student_id)
            if s is not None:
                return s, s.ready
            token = secrets.token_hex(16)
            s = Session(student_id, token, time.time(), self._new_bucket())
            fut = self.store.put_session(student_id, token, s.created)
            s.ready = fut
            self._by_student[student_id] = s
            self._by_token[token] = s
            return s, fut

    def mark_durable(self, s):
        s.ready = None

    def discard(self, s):
        """Session creation failed to commit: forget it."""
        with self._lock:
            if self._by_student.get(s.student_id) is s:
                del self._by_student[s.student_id]
                self._by_token.pop(s.token, None)

    def by_token(self, token):
        with self._lock:
            return self._by_token.get(token)

    def attach(self, s, closer):
        """Bind a connection to the session. Returns the previous connection's closer (or None)."""
        with self._lock:
            prev, s.closer = s.closer, closer
            return prev

    def detach(self, s, closer):
        with self._lock:
            if s.closer is closer:
                s.closer = None
