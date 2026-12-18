"""Run:  python -m loadgen --clients 2000 --arrival 60 --out results/run1"""
import argparse
import asyncio
import ipaddress
import json
import os
import random
import socket
import sys

from .client import Stats, Student, slow_client


def pct(xs, q):
    if not xs:
        return None
    xs = sorted(xs)
    return xs[min(len(xs) - 1, max(0, int(q / 100 * len(xs) + 0.5) - 1))]


def jain(xs):
    xs = [x for x in xs if x > 0]
    return (sum(xs) ** 2) / (len(xs) * sum(x * x for x in xs)) if xs else None


def summarise(st):
    out = {"counts": st.count, "latency": {}}
    for kind in ("LOGIN", "GET_PAPER", "SAVE", "HEARTBEAT", "SUBMIT"):
        xs = [l for _, k, l in st.lat if k == kind]
        if xs:
            out["latency"][kind] = {"n": len(xs), "mean": sum(xs) / len(xs), "p50": pct(xs, 50),
                                    "p95": pct(xs, 95), "p99": pct(xs, 99), "max": max(xs)}
    out["setup"] = {"n": len(st.setup), "p95": pct(st.setup, 95), "max": max(st.setup, default=None),
                    "over_0.9s": sum(x > 0.9 for x in st.setup),
                    "over_2.9s": sum(x > 2.9 for x in st.setup)}
    per = {}
    for sid, k, l in st.lat:
        if k == "SAVE":
            per.setdefault(sid, []).append(l)
    means = [sum(v) / len(v) for v in per.values()]
    out["jain_save_latency"] = jain(means)
    out["jain_save_rate"] = jain([1 / m for m in means if m > 0])
    return out


def parser():
    ap = argparse.ArgumentParser(description="Exam load generator")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=5000)
    ap.add_argument("--clients", type=int, default=100)
    ap.add_argument("--start-id", type=int, default=0)
    ap.add_argument("--group", default="c", help="label, used as student-id prefix")
    ap.add_argument("--source-ips", default="", help="comma separated local addresses")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--arrival", type=float, default=60.0)
    ap.add_argument("--save-interval", type=float, default=30.0)
    ap.add_argument("--hb-interval", type=float, default=15.0)
    ap.add_argument("--spike", type=float, default=5.0, help="submit window before the deadline")
    ap.add_argument("--flaky", type=float, default=0.05)
    ap.add_argument("--offline-max", type=float, default=5.0)
    ap.add_argument("--slow", type=int, default=0, help="number of slow (byte trickling) clients")
    ap.add_argument("--slow-byte-interval", type=float, default=5.0)
    ap.add_argument("--slow-ip", default="", help="local address for slow clients")
    ap.add_argument("--slow-seconds", type=float, default=0, help="only slow clients: how long to run")
    ap.add_argument("--per-request", action="store_true", help="one connection per request")
    ap.add_argument("--closer", choices=["server", "client"], default="server")
    ap.add_argument("--nagle", action="store_true", help="leave Nagle on (no TCP_NODELAY)")
    ap.add_argument("--no-backoff", action="store_true")
    ap.add_argument("--timeout", type=float, default=15.0)
    ap.add_argument("--connect-timeout", type=float, default=20.0)
    ap.add_argument("--max-tries", type=int, default=12)
    ap.add_argument("--n-questions", type=int, default=50)
    ap.add_argument("--out", default="results/run")
    return ap


async def amain(a):
    st = Stats()
    ips = [x for x in a.source_ips.split(",") if x]
    master = random.Random(a.seed)
    students = [Student("%s%05d" % (a.group, a.start_id + i), a, st,
                        ips[i % len(ips)] if ips else None,
                        random.Random(master.getrandbits(64))) for i in range(a.clients)]
    stop = asyncio.Event()
    slow = [asyncio.create_task(slow_client(a, st, stop)) for _ in range(a.slow)]
    if a.slow:
        await asyncio.sleep(1)            # let them occupy slots first
    await asyncio.gather(*(s.run() for s in students))
    if not students:
        await asyncio.sleep(a.slow_seconds)
    stop.set()
    for t in slow:
        t.cancel()
    await asyncio.gather(*slow, return_exceptions=True)
    return st


def main(argv=None):
    a = parser().parse_args(argv)
    # Safety: this tool only talks to loopback or private (lab) addresses.
    addr = ipaddress.ip_address(socket.gethostbyname(a.host))
    if not (addr.is_private or addr.is_loopback):
        sys.exit("refusing to load-test a public address: %s" % addr)
    try:
        import resource
        _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    except (ImportError, ValueError, OSError):
        pass
    st = asyncio.run(amain(a))
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    summary = summarise(st)
    for suffix, data in ((".summary.json", summary), (".ledger.json", st.ledger),
                         (".raw.json", {"lat": st.lat, "setup": st.setup, "counts": st.count})):
        with open(a.out + suffix, "w") as f:
            json.dump(data, f)
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
