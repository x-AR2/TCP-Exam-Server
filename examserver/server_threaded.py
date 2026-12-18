"""V1: thread-per-connection server.

One accept loop; every accepted connection gets its own thread that reads a frame,
handles it, writes the reply, and repeats. Simple, but each connection costs a thread
(memory for the stack and scheduler work), which is why it degrades first as the client
count grows.

Run:  python -m examserver.server_threaded --port 5000
"""

import socket
import threading
import time

from . import protocol as proto
from .app import App, run_forever
from .config import parse
from .core import ConnState, Pending
from .netutil import make_listen_socket, tune_socket


class ThreadedServer:
    def __init__(self, cfg, app: App):
        self.cfg = cfg
        self.app = app
        self.svc = app.svc
        self.metrics = app.metrics
        self.listener = None
        self.port = cfg.port
        self._stop = threading.Event()
        self._conns = set()
        self._conns_lock = threading.Lock()
        self._thread = None

    # ------------------------------------------------------------ lifecycle
    def start(self):
        threading.stack_size(512 * 1024)       # 2000+ threads: keep the per-thread stack small
        self.listener = make_listen_socket(self.cfg)
        self.port = self.listener.getsockname()[1]
        self._thread = threading.Thread(target=self._accept_loop, name="accept", daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        try:                                   # wake the blocking accept() (closing alone does not on Linux)
            host = "127.0.0.1" if self.cfg.host in ("0.0.0.0", "") else self.cfg.host
            socket.create_connection((host, self.port), timeout=0.5).close()
        except OSError:
            pass
        try:
            self.listener.close()
        except OSError:
            pass
        with self._conns_lock:
            conns = list(self._conns)
        for c in conns:
            try:
                c.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        if self._thread:
            self._thread.join(timeout=3)
        time.sleep(0.05)

    # ------------------------------------------------------------ accept loop
    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                conn, addr = self.listener.accept()
            except OSError:
                break
            if self._stop.is_set():
                conn.close()
                break
            self.metrics.inc("accepts")
            self.svc.setup_cost()
            ip = addr[0]
            gate, ips = self.app.gate, self.app.ips
            if not gate.conn_enter():
                self._reject(conn, "server_full")
                continue
            ok, reason = ips.admit(ip)
            if not ok:
                gate.conn_leave()
                self._reject(conn, reason)
                continue
            try:
                threading.Thread(target=self._handle, args=(conn, ip), daemon=True).start()
            except RuntimeError:               # cannot start another thread
                ips.release(ip)
                gate.conn_leave()
                self._reject(conn, "no_threads")

    def _reject(self, conn, reason):
        """Graceful rejection: tell the client why and when to retry, then close (server closes first)."""
        self.metrics.inc("rejected_" + reason)
        try:
            proto.send_frame(conn, self.svc.busy(None, reason), timeout=1.0)
        except OSError:
            pass
        finally:
            conn.close()

    # ------------------------------------------------------------ one connection
    def _handle(self, conn, ip):
        cfg, svc, metrics = self.cfg, self.svc, self.metrics
        with self._conns_lock:
            self._conns.add(conn)
        tune_socket(conn, cfg, metrics)

        def closer():
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        cs = ConnState(ip, closer)
        try:
            while True:
                idle = cfg.idle_timeout if cs.session else cfg.unauth_timeout
                msg = proto.recv_frame(conn, idle_timeout=idle, frame_timeout=cfg.frame_timeout,
                                       max_len=cfg.max_request)
                t0 = time.monotonic()
                mtype = msg.get("type")
                metrics.inc("req_" + str(mtype)[:16])
                kind = svc.gate_kind(msg)
                entered = self.app.gate.enter(kind)
                try:
                    if not entered:
                        metrics.inc("shed_" + kind)
                        reply = svc.busy(msg, "overloaded_" + kind)
                    else:
                        reply = svc.process(cs, msg)
                        if isinstance(reply, Pending):
                            try:
                                res = reply.future.result(timeout=cfg.store_timeout)
                                reply = reply.finish(res, None)
                            except Exception as exc:      # includes store timeout
                                reply = reply.finish(None, exc)
                    proto.send_frame(conn, reply, timeout=cfg.write_timeout)
                finally:
                    if entered:
                        self.app.gate.leave(kind)
                svc.record(mtype, time.monotonic() - t0)
                if msg.get("bye") is True:
                    break
                if (cfg.close_after_submit and mtype == "SUBMIT" and reply.get("ok")):
                    break
        except proto.IdleTimeout:
            metrics.inc("timeout_idle" if cs.session else "timeout_unauth")
        except proto.FrameTimeout:
            metrics.inc("timeout_frame")
        except proto.ProtocolError:
            metrics.inc("protocol_errors")
        except proto.ConnectionClosed:
            metrics.inc("closed_by_peer")
        except OSError:                        # reset, write timeout, shutdown from another thread
            metrics.inc("conn_errors")
        finally:
            if cs.session is not None:
                self.app.sessions.detach(cs.session, closer)
            svc.release_ip(cs)
            self.app.gate.conn_leave()
            with self._conns_lock:
                self._conns.discard(conn)
            try:
                conn.close()
            except OSError:
                pass
            metrics.inc("closed")


def main(argv=None):
    cfg = parse(argv, "Exam server V1: thread per connection")
    run_forever(ThreadedServer, cfg, "threaded")


if __name__ == "__main__":
    main()
