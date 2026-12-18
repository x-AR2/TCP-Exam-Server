"""All tunable settings in one place, with command-line flags (used by both servers)."""

import argparse
from dataclasses import dataclass, fields


@dataclass
class Config:
    # network
    host: str = "0.0.0.0"
    port: int = 5000
    backlog: int = 1024            # listen() backlog; the kernel caps it at net.core.somaxconn
    nodelay: bool = True           # TCP_NODELAY on accepted sockets
    sndbuf: int = 0                # SO_SNDBUF in bytes (0 = leave to kernel autotuning)
    rcvbuf: int = 0                # SO_RCVBUF in bytes (0 = leave to kernel autotuning)
    cc: str = ""                   # congestion control per socket, e.g. cubic / reno / bbr
    # exam
    db_path: str = "exam.db"
    fresh: bool = False            # delete the database file at start
    exam_duration: float = 3600.0  # seconds, counted from the first start of a fresh database
    grace: float = 5.0             # seconds after the deadline in which in-flight requests are still accepted
    paper_kb: int = 100            # size of the generated question paper
    n_questions: int = 50
    # durability
    flush: str = "group"           # per_save | group
    group_window_ms: float = 0.0   # extra wait to collect a bigger group (0 = only what is already queued)
    group_max: int = 256
    sync: str = "full"             # SQLite synchronous mode: full | normal | off (off is NOT durable)
    store_timeout: float = 30.0
    # timeouts (seconds)
    idle_timeout: float = 45.0     # no frame for this long on a logged-in connection -> close (3 missed 15 s heartbeats)
    unauth_timeout: float = 10.0   # first frame (LOGIN/RESUME) must arrive within this
    frame_timeout: float = 10.0    # a started frame must complete within this
    write_timeout: float = 30.0    # sending a reply (e.g. the paper to a slow client) must finish within this
    keepalive_idle: int = 30       # kernel keep-alive: idle seconds before the first probe
    keepalive_interval: int = 10
    keepalive_count: int = 3
    # limits
    max_conns: int = 3000
    ip_max_conns: int = 500        # loose, pre-login, NAT friendly
    ip_rate: float = 100.0         # new connections per second per IP (token bucket)
    ip_burst: float = 300.0
    sess_rate: float = 5.0         # requests per second per session after login
    sess_burst: float = 20.0
    max_inflight: int = 2000
    max_paper_inflight: int = 64
    busy_retry_ms: int = 1000
    max_request: int = 65536
    conn_setup_cost_ms: float = 0.0  # artificial: busy-wait per new connection (to show accept-queue effects)
    close_after_submit: bool = True  # server closes first after a successful SUBMIT
    # observability
    metrics_path: str = ""
    metrics_interval: float = 1.0


def _flag(name):
    return "--" + name.replace("_", "-")


def add_args(parser: argparse.ArgumentParser):
    for f in fields(Config):
        default = f.default
        if f.type is bool:
            parser.add_argument(_flag(f.name), dest=f.name, default=default,
                                action=argparse.BooleanOptionalAction)
        else:
            parser.add_argument(_flag(f.name), dest=f.name, type=f.type, default=default)
    return parser


def from_args(args) -> Config:
    return Config(**{f.name: getattr(args, f.name) for f in fields(Config)})


def parse(argv=None, description="Exam server") -> Config:
    parser = argparse.ArgumentParser(description=description)
    add_args(parser)
    return from_args(parser.parse_args(argv))
