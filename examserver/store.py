"""Durable storage (requirement F5): SQLite in WAL mode with one writer thread.

Rule: a result is returned to the caller only AFTER the transaction containing it has
committed (COMMIT with synchronous=FULL syncs the WAL file to disk).

Flush policies
--------------
per_save : every operation is its own transaction -> one fsync per operation.
group    : the writer takes the first queued operation, then every operation already
           waiting (and, if group_window_ms > 0, those arriving in that window), writes
           them in ONE transaction -> one fsync for the whole batch (group commit).
           No operation is acknowledged before the commit that holds it.

Callers get a concurrent.futures.Future. Threaded code calls .result(); asyncio code
uses asyncio.wrap_future().
"""

import queue
import sqlite3
import threading
import time
from concurrent.futures import Future

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sessions(
    student_id TEXT PRIMARY KEY, token TEXT UNIQUE NOT NULL, created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS saves(
    student_id TEXT NOT NULL, seq INTEGER NOT NULL, qid INTEGER NOT NULL,
    answer TEXT NOT NULL, ts REAL NOT NULL,
    PRIMARY KEY(student_id, seq)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS submits(
    student_id TEXT PRIMARY KEY, seq INTEGER NOT NULL, ts REAL NOT NULL);
"""


def _resolve(fut, value):
    try:
        if isinstance(value, Exception):
            fut.set_exception(value)
        else:
            fut.set_result(value)
    except Exception:       # future was cancelled by a caller that timed out
        pass


class Store:
    def __init__(self, path, flush="group", group_window_ms=0.0, group_max=256,
                 sync="full", metrics=None):
        if flush not in ("per_save", "group"):
            raise ValueError("flush must be per_save or group")
        if sync not in ("full", "normal", "off"):
            raise ValueError("sync must be full, normal or off")
        self.path = path
        self.flush = flush
        self.window = group_window_ms / 1000.0
        self.group_max = 1 if flush == "per_save" else group_max
        self.sync = sync
        self.metrics = metrics
        self._q = queue.Queue()
        self.commits = 0
        self.ops = 0
        self.max_batch = 0

        init = sqlite3.connect(path, isolation_level=None)
        init.execute("PRAGMA journal_mode=WAL")
        init.executescript(SCHEMA)
        init.close()

        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._run, name="store-writer", daemon=True)
        self._thread.start()
        self._ready.wait(10)

    # ------------------------------------------------------------ startup helpers
    def _direct(self):
        return sqlite3.connect(self.path, isolation_level=None)

    def get_meta(self, key):
        c = self._direct()
        try:
            row = c.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
            return row[0] if row else None
        finally:
            c.close()

    def set_meta_if_absent(self, key, value):
        """Returns the stored value (the existing one if the key was already there)."""
        c = self._direct()
        try:
            c.execute("INSERT OR IGNORE INTO meta(k,v) VALUES(?,?)", (key, str(value)))
            return c.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()[0]
        finally:
            c.close()

    def load_all(self):
        """Everything needed to rebuild memory state after a restart."""
        c = self._direct()
        try:
            sessions = c.execute("SELECT student_id, token, created FROM sessions").fetchall()
            saves = c.execute("SELECT student_id, seq, qid FROM saves").fetchall()
            submits = c.execute("SELECT student_id, seq FROM submits").fetchall()
            return sessions, saves, submits
        finally:
            c.close()

    # ------------------------------------------------------------ write API (async results)
    def put_session(self, student_id, token, created) -> Future:
        return self._enqueue(("session", (student_id, token, created)))

    def put_save(self, student_id, seq, qid, answer) -> Future:
        return self._enqueue(("save", (student_id, seq, qid, answer, time.time())))

    def put_submit(self, student_id, seq) -> Future:
        return self._enqueue(("submit", (student_id, seq, time.time())))

    def queue_length(self):
        return self._q.qsize()

    def _enqueue(self, op):
        fut = Future()
        self._q.put((op[0], op[1], fut))
        return fut

    def close(self):
        self._q.put(None)
        self._thread.join(timeout=15)

    # ------------------------------------------------------------ writer thread
    def _run(self):
        conn = sqlite3.connect(self.path, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=%s" % self.sync.upper())
        conn.execute("PRAGMA busy_timeout=5000")
        self._ready.set()
        stop = False
        while not stop:
            item = self._q.get()
            if item is None:
                break
            batch = [item]
            if self.group_max > 1:
                deadline = time.monotonic() + self.window
                while len(batch) < self.group_max:
                    try:
                        left = deadline - time.monotonic()
                        nxt = self._q.get(timeout=left) if left > 0 else self._q.get_nowait()
                    except queue.Empty:
                        break
                    if nxt is None:
                        stop = True
                        break
                    batch.append(nxt)
            self._commit(conn, batch)
        conn.close()

    def _apply(self, conn, kind, a):
        if kind == "session":
            cur = conn.execute(
                "INSERT OR IGNORE INTO sessions(student_id,token,created) VALUES(?,?,?)", a)
            return {"created": cur.rowcount == 1}
        if kind == "save":
            student_id, seq = a[0], a[1]
            if conn.execute("SELECT 1 FROM saves WHERE student_id=? AND seq=?",
                            (student_id, seq)).fetchone():
                return {"dup": True}
            if conn.execute("SELECT 1 FROM submits WHERE student_id=?", (student_id,)).fetchone():
                return {"rejected": "submitted"}
            conn.execute("INSERT INTO saves(student_id,seq,qid,answer,ts) VALUES(?,?,?,?,?)", a)
            return {"dup": False}
        if kind == "submit":
            cur = conn.execute(
                "INSERT OR IGNORE INTO submits(student_id,seq,ts) VALUES(?,?,?)", a)
            return {"dup": cur.rowcount == 0}
        raise ValueError(kind)

    def _commit(self, conn, batch):
        t0 = time.monotonic()
        try:
            conn.execute("BEGIN IMMEDIATE")
        except Exception as exc:
            for _, _, fut in batch:
                _resolve(fut, exc)
            return
        results = []
        for kind, args, _ in batch:
            try:
                results.append(self._apply(conn, kind, args))
            except Exception as exc:
                results.append(exc)
        try:
            conn.execute("COMMIT")
        except Exception as exc:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            for _, _, fut in batch:
                _resolve(fut, exc)
            return
        dt = time.monotonic() - t0
        self.commits += 1
        self.ops += len(batch)
        self.max_batch = max(self.max_batch, len(batch))
        if self.metrics:
            self.metrics.inc("store_commits")
            self.metrics.inc("store_ops", len(batch))
            self.metrics.observe("store_commit", dt)
        # Only now (after the commit) do the callers learn the result.
        for (_, _, fut), res in zip(batch, results):
            _resolve(fut, res)
