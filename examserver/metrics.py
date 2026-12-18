"""Counters, gauges, latency histograms and a JSON-lines logger (requirement F9).

The logger writes one JSON object per interval. Each line has:
  ts, counters{}, gauges{}, hist{name:{count,mean,p50,p95,p99,max}}, proc{cpu_seconds,rss_mb,fds,threads}
so graphs (connections over time, queue length, CPU, ...) can be drawn directly.
"""

import json
import math
import os
import threading
import time
from collections import defaultdict


class Histogram:
    """Log-scaled buckets (5% wide) from 10 microseconds up; constant memory.

    Percentiles are the upper edge of the bucket, so they are accurate to about 5%.
    """

    BASE = 1e-5
    FACTOR = 1.05
    N = 380
    _LOGF = math.log(FACTOR)

    def __init__(self):
        self.counts = [0] * self.N
        self.count = 0
        self.total = 0.0
        self.max = 0.0

    def observe(self, v: float):
        if v <= self.BASE:
            i = 0
        else:
            i = min(self.N - 1, int(math.ceil(math.log(v / self.BASE) / self._LOGF)))
        self.counts[i] += 1
        self.count += 1
        self.total += v
        if v > self.max:
            self.max = v

    def percentile(self, p: float) -> float:
        if self.count == 0:
            return 0.0
        target = math.ceil(p / 100.0 * self.count)
        run = 0
        for i, c in enumerate(self.counts):
            run += c
            if run >= target:
                return min(self.BASE * (self.FACTOR ** i), self.max) if i else self.BASE
        return self.max

    def summary(self) -> dict:
        return {
            "count": self.count,
            "mean": (self.total / self.count) if self.count else 0.0,
            "p50": self.percentile(50),
            "p95": self.percentile(95),
            "p99": self.percentile(99),
            "max": self.max,
        }


def proc_stats() -> dict:
    """Process CPU seconds, RSS (MB), open file descriptors, threads. None where unavailable."""
    out = {"cpu_seconds": time.process_time(), "rss_mb": None, "fds": None, "threads": None}
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    out["rss_mb"] = int(line.split()[1]) / 1024.0
                elif line.startswith("Threads:"):
                    out["threads"] = int(line.split()[1])
        out["fds"] = len(os.listdir("/proc/self/fd"))
    except OSError:
        out["threads"] = threading.active_count()
    return out


class Metrics:
    def __init__(self):
        self._lock = threading.Lock()
        self.counters = defaultdict(int)
        self.hists = defaultdict(Histogram)
        self.gauges = {}
        self._stop = threading.Event()
        self._thread = None

    def inc(self, name: str, n: int = 1):
        with self._lock:
            self.counters[name] += n

    def observe(self, name: str, seconds: float):
        with self._lock:
            self.hists[name].observe(seconds)

    def gauge(self, name: str, fn):
        """Register a function that returns the current value of a gauge."""
        self.gauges[name] = fn

    def snapshot(self) -> dict:
        with self._lock:
            counters = dict(self.counters)
            hist = {k: h.summary() for k, h in self.hists.items()}
        gauges = {}
        for k, fn in self.gauges.items():
            try:
                gauges[k] = fn()
            except Exception:
                gauges[k] = None
        return {"ts": time.time(), "counters": counters, "gauges": gauges,
                "hist": hist, "proc": proc_stats()}

    def start_logger(self, path: str, interval: float = 1.0):
        if not path:
            return
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._fh = open(path, "w", buffering=1)

        def loop():
            while not self._stop.wait(interval):
                self._write()

        self._thread = threading.Thread(target=loop, name="metrics", daemon=True)
        self._thread.start()

    def _write(self):
        try:
            self._fh.write(json.dumps(self.snapshot()) + "\n")
        except (OSError, ValueError):
            pass

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2)
            self._write()                      # final line
            try:
                self._fh.close()
            except OSError:
                pass
            self._thread = None
