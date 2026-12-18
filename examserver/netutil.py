"""Socket helpers: listening socket, TCP_NODELAY, keep-alive, buffers, congestion control."""

import os
import socket
import sys


def make_listen_socket(cfg, listen=True):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if os.name != "nt":                     # on Windows SO_REUSEADDR allows port hijacking
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if cfg.rcvbuf:                          # must be set before listen() to affect the handshake window
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, cfg.rcvbuf)
    if cfg.sndbuf:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, cfg.sndbuf)
    s.bind((cfg.host, cfg.port))
    if listen:
        s.listen(cfg.backlog)
    return s


def set_keepalive(sock, idle, interval, count):
    """Enable kernel keep-alive. Worst-case dead-peer detection ~ idle + interval * count."""
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if hasattr(socket, "TCP_KEEPIDLE"):                       # Linux
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, idle)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, interval)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, count)
        elif sys.platform == "darwin":
            sock.setsockopt(socket.IPPROTO_TCP, 0x10, idle)       # TCP_KEEPALIVE
        elif sys.platform == "win32" and hasattr(sock, "ioctl"):
            sock.ioctl(socket.SIO_KEEPALIVE_VALS, (1, idle * 1000, interval * 1000))
    except (OSError, AttributeError):
        pass


def tune_socket(sock, cfg, metrics=None):
    """Apply per-connection options to an accepted socket (also works on asyncio's TransportSocket)."""
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1 if cfg.nodelay else 0)
    except OSError:
        pass
    set_keepalive(sock, cfg.keepalive_idle, cfg.keepalive_interval, cfg.keepalive_count)
    if cfg.cc and hasattr(socket, "TCP_CONGESTION"):
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_CONGESTION, cfg.cc.encode())
        except OSError:
            if metrics:
                metrics.inc("cc_set_failed")
