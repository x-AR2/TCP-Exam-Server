"""V3: event-driven server (asyncio).

One event loop thread serves every connection. A connection costs a small object, not a
thread, so thousands of mostly idle connections (heartbeats every 15 s) are cheap.
The database writer still runs in its own thread; the loop awaits its Future.

Run:  python -m examserver.server_async --port 5000
"""

import asyncio
import threading
import time

from . import protocol as proto
from .app import App, run_forever
from .config import parse
from .core import ConnState, Pending
from .netutil import make_listen_socket, tune_socket


class AsyncServer:
    def __init__(self, cfg, app: App):
        self.cfg = cfg
        self.app = app
        self.svc = app.svc
        self.metrics = app.metrics
        self.port = cfg.port
        self._thread = None
        self._loop = None
        self._stop_event = None
        self._ready = threading.Event()
        self._error = None

    # ------------------------------------------------------------ lifecycle
    def start(self):
        self._thread = threading.Thread(target=self._run, name="asyncio-loop", daemon=True)
        self._thread.start()
        self._ready.wait(10)
        if self._error:
            raise self._error

    def stop(self):
        if self._loop and self._stop_event:
            self._loop.call_soon_threadsafe(self._stop_event.set)
        if self._thread:
            self._thread.join(timeout=5)

    def _run(self):
        try:
            asyncio.run(self._main())
        except Exception as exc:               # pragma: no cover
            self._error = exc
            self._ready.set()

    async def _main(self):
        self._loop = asyncio.get_running_loop()
        self._stop_event = asyncio.Event()
        sock = make_listen_socket(self.cfg, listen=False)
        self.port = sock.getsockname()[1]
        # backlog must be passed again: create_server() calls listen(backlog) itself (default 100)
        server = await asyncio.start_server(self._on_conn, sock=sock, backlog=self.cfg.backlog,
                                            limit=2 ** 16)
        self._ready.set()
        await self._stop_event.wait()
        server.close()

    # ------------------------------------------------------------ one connection
    async def _reject(self, writer, reason):
        self.metrics.inc("rejected_" + reason)
        try:
            writer.write(proto.encode(self.svc.busy(None, reason)))
            await asyncio.wait_for(writer.drain(), 1.0)
        except Exception:
            pass
        finally:
            writer.close()

    async def _on_conn(self, reader, writer):
        cfg, svc, metrics = self.cfg, self.svc, self.metrics
        gate, ips = self.app.gate, self.app.ips
        peer = writer.get_extra_info("peername")
        ip = peer[0] if peer else "?"
        metrics.inc("accepts")
        svc.setup_cost()
        if not gate.conn_enter():
            await self._reject(writer, "server_full")
            return
        ok, reason = ips.admit(ip)
        if not ok:
            gate.conn_leave()
            await self._reject(writer, reason)
            return

        sock = writer.get_extra_info("socket")
        if sock is not None:
            tune_socket(sock, cfg, metrics)

        def closer():
            writer.close()

        cs = ConnState(ip, closer)
        try:
            while True:
                idle = cfg.idle_timeout if cs.session else cfg.unauth_timeout
                msg = await proto.read_frame(reader, idle_timeout=idle,
                                             frame_timeout=cfg.frame_timeout,
                                             max_len=cfg.max_request)
                t0 = time.monotonic()
                mtype = msg.get("type")
                metrics.inc("req_" + str(mtype)[:16])
                kind = svc.gate_kind(msg)
                entered = gate.enter(kind)
                try:
                    if not entered:
                        metrics.inc("shed_" + kind)
                        reply = svc.busy(msg, "overloaded_" + kind)
                    else:
                        reply = svc.process(cs, msg)
                        if isinstance(reply, Pending):
                            try:
                                # shield: a timeout here must not cancel the shared store future
                                res = await asyncio.wait_for(
                                    asyncio.shield(asyncio.wrap_future(reply.future)),
                                    cfg.store_timeout)
                                reply = reply.finish(res, None)
                            except asyncio.CancelledError:
                                raise
                            except Exception as exc:
                                reply = reply.finish(None, exc)
                    writer.write(proto.encode(reply))
                    try:
                        await asyncio.wait_for(writer.drain(), cfg.write_timeout)
                    except asyncio.TimeoutError:
                        metrics.inc("timeout_write")
                        writer.transport.abort()
                        return
                finally:
                    if entered:
                        gate.leave(kind)
                svc.record(mtype, time.monotonic() - t0)
                if msg.get("bye") is True:
                    break
                if cfg.close_after_submit and mtype == "SUBMIT" and reply.get("ok"):
                    break
        except proto.IdleTimeout:
            metrics.inc("timeout_idle" if cs.session else "timeout_unauth")
        except proto.FrameTimeout:
            metrics.inc("timeout_frame")
        except proto.ProtocolError:
            metrics.inc("protocol_errors")
        except proto.ConnectionClosed:
            metrics.inc("closed_by_peer")
        except OSError:
            metrics.inc("conn_errors")
        finally:
            if cs.session is not None:
                self.app.sessions.detach(cs.session, closer)
            svc.release_ip(cs)
            gate.conn_leave()
            try:
                writer.close()
            except Exception:
                pass
            metrics.inc("closed")


def main(argv=None):
    cfg = parse(argv, "Exam server V3: asyncio event loop")
    run_forever(AsyncServer, cfg, "async")


if __name__ == "__main__":
    main()
