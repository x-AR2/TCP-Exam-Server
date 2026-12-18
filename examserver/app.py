"""Builds the whole server stack from a Config (shared by both server models)."""

import os
import signal
import time

from .core import ExamService
from .limits import Gate, IPLimiter
from .metrics import Metrics
from .session import SessionManager
from .store import Store


class App:
    def __init__(self, cfg):
        self.cfg = cfg
        if cfg.fresh:
            for suffix in ("", "-wal", "-shm"):
                try:
                    os.remove(cfg.db_path + suffix)
                except FileNotFoundError:
                    pass
        self.metrics = Metrics()
        self.store = Store(cfg.db_path, flush=cfg.flush, group_window_ms=cfg.group_window_ms,
                           group_max=cfg.group_max, sync=cfg.sync, metrics=self.metrics)
        self.sessions = SessionManager(self.store, cfg)
        restored = self.sessions.load()
        self.gate = Gate(cfg.max_conns, cfg.max_inflight, cfg.max_paper_inflight)
        self.ips = IPLimiter(cfg.ip_max_conns, cfg.ip_rate, cfg.ip_burst)
        self.svc = ExamService(cfg, self.store, self.sessions, self.gate, self.ips, self.metrics)
        self.restored_sessions = restored
        self.metrics.start_logger(cfg.metrics_path, cfg.metrics_interval)

    def close(self):
        self.store.close()                     # flushes queued writes
        self.metrics.stop()


def run_forever(server_factory, cfg, name):
    """Start a server, print one status line, wait for Ctrl+C / SIGTERM, then shut down cleanly."""
    app = App(cfg)
    server = server_factory(cfg, app)

    def _term(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _term)
    server.start()
    print("[%s] listening on %s:%d backlog=%d flush=%s restored_sessions=%d exam_remaining=%.0fs" % (
        name, cfg.host, server.port, cfg.backlog, cfg.flush, app.restored_sessions,
        app.svc.remaining()), flush=True)
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()
        app.close()
        print("[%s] stopped" % name, flush=True)
