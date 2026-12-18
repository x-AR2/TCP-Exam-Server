"""Connection, rate and NAT-aware limits (requirement F8, constraint 2.4).

NAT problem: a whole lab can share one public IP, so a strict per-IP limit locks out
the lab. The design therefore uses three layers:

1. Before login (we do not know who the client is): LOOSE per-IP limits
   (many concurrent connections, a generous connection-rate token bucket) plus a short
   time limit to send the first frame (stops idle/slow clients holding slots).
2. After login: the limit is per SESSION (token bucket on requests). A student behind a
   shared NAT is limited as an individual, never as part of the lab.
3. Global caps on connections and in-flight requests protect the server itself.
"""

import threading
import time


class TokenBucket:
    def __init__(self, rate: float, burst: float):
        self.rate = float(rate)
        self.burst = float(burst)
        self.tokens = float(burst)
        self.last = time.monotonic()

    def _refill(self, now):
        self.tokens = min(self.burst, self.tokens + (now - self.last) * self.rate)
        self.last = now

    def allow(self, n: float = 1.0, now=None) -> bool:
        now = time.monotonic() if now is None else now
        self._refill(now)
        if self.tokens >= n:
            self.tokens -= n
            return True
        return False

    def level(self, now=None) -> float:
        self._refill(time.monotonic() if now is None else now)
        return self.tokens

    def retry_after(self, n: float = 1.0) -> float:
        need = max(0.0, n - self.tokens)
        return need / self.rate if self.rate > 0 else 1.0


class IPLimiter:
    """Loose per-IP limits used BEFORE login."""

    def __init__(self, max_conns: int, rate: float, burst: float):
        self.max_conns = max_conns
        self.rate = rate
        self.burst = burst
        self._lock = threading.Lock()
        self._ips = {}          # ip -> [open_conns, TokenBucket]

    def admit(self, ip: str):
        """Returns (True, "") or (False, reason)."""
        with self._lock:
            e = self._ips.get(ip)
            if e is None:
                e = self._ips[ip] = [0, TokenBucket(self.rate, self.burst)]
            if e[0] >= self.max_conns:
                return False, "ip_conns"
            if not e[1].allow():
                return False, "ip_rate"
            e[0] += 1
            return True, ""

    def release(self, ip: str):
        with self._lock:
            e = self._ips.get(ip)
            if e is None:
                return
            e[0] = max(0, e[0] - 1)
            if e[0] == 0 and e[1].level() >= self.burst:
                del self._ips[ip]          # idle and full bucket: forget it (bounds memory)

    def open_conns(self, ip: str) -> int:
        with self._lock:
            e = self._ips.get(ip)
            return e[0] if e else 0

    def tracked_ips(self) -> int:
        with self._lock:
            return len(self._ips)


class Gate:
    """Global caps: open connections and in-flight requests (two classes)."""

    def __init__(self, max_conns: int, max_inflight: int, max_paper: int):
        self.max_conns = max_conns
        self.max_inflight = max_inflight
        self.max_paper = max_paper
        self._lock = threading.Lock()
        self.conns = 0
        self.inflight = {"req": 0, "paper": 0}

    def conn_enter(self) -> bool:
        with self._lock:
            if self.conns >= self.max_conns:
                return False
            self.conns += 1
            return True

    def conn_leave(self):
        with self._lock:
            self.conns = max(0, self.conns - 1)

    def enter(self, kind: str) -> bool:
        limit = self.max_paper if kind == "paper" else self.max_inflight
        with self._lock:
            if self.inflight[kind] >= limit:
                return False
            self.inflight[kind] += 1
            return True

    def leave(self, kind: str):
        with self._lock:
            self.inflight[kind] = max(0, self.inflight[kind] - 1)

    def total_inflight(self) -> int:
        with self._lock:
            return sum(self.inflight.values())
