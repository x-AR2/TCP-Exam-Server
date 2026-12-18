"""Analytical capacity model (section 4.4). Replace the measured inputs with YOUR numbers.
python3 analysis/capacity.py --service-ms 0.5 --commit-ms 4
"""
import argparse

ap = argparse.ArgumentParser()
ap.add_argument("--n", type=int, default=2000)
ap.add_argument("--arrival", type=float, default=60)
ap.add_argument("--service-ms", type=float, default=0.5, help="server CPU per request (measure)")
ap.add_argument("--commit-ms", type=float, default=4.0, help="mean store_commit from metrics (measure)")
ap.add_argument("--rtt-ms", type=float, default=120)
ap.add_argument("--save", type=float, default=30)
ap.add_argument("--hb", type=float, default=15)
ap.add_argument("--time-wait", type=float, default=60)
ap.add_argument("--ports", type=int, default=28232, help="from net.ipv4.ip_local_port_range")
ap.add_argument("--loss", type=float, default=0.02)
a = ap.parse_args()
S, C = a.service_ms / 1e3, a.commit_ms / 1e3

lam = a.n / a.arrival
print("Burst: lambda = %.1f conn/s" % lam)
print("  SYN queue ~ lambda*RTT = %.1f" % (lam * a.rtt_ms / 1e3))
for w in (0.01, 0.1, 1.0):
    print("  accept queue if accept stalls %.2fs ~ %.0f" % (w, lam * w))

for name, l in (("steady", a.n / a.save + a.n / a.hb), ("spike", a.n / 5)):
    rho = l * S
    print("%s: lambda = %.0f req/s, M/M/1 rho = %.3f" % (name, l, rho))
    if rho < 1:
        w = S / (1 - rho)
        print("  W = %.3f ms, Little L = lambda*W = %.2f" % (w * 1e3, l * w))
    else:
        print("  unstable: queue grows by %.0f req/s" % (l - 1 / S))

spike = a.n / 5
print("Durability at spike (%.0f writes/s):" % spike)
print("  per-save capacity = %.0f/s -> %s" % (1 / C, "OK" if 1 / C > spike else
      "backlog, last submit waits ~%.1f s" % (a.n * C - 5)))
print("  group commit: mean batch ~ lambda*commit = %.1f, added latency <= 2 commits = %.0f ms" % (
      max(1, spike * C), 2 * a.commit_ms))

print("TIME_WAIT = rate*%.0fs; port limit = %.0f new conn/s per source IP and destination"
      % (a.time_wait, a.ports / a.time_wait))
for rate in (lam, a.n / a.save):
    print("  at %.1f conn/s -> %.0f sockets" % (rate, rate * a.time_wait))

p = a.loss
# Linux: initial RTO 1 s, doubling; k lost SYNs cost 2^k - 1 seconds (check tcp_syn_retries)
exp = sum((p ** k) * (1 - p) * (2 ** k - 1) for k in range(7))
print("SYN loss p=%.2f: expected extra setup delay = %.0f ms; P(>=1s)=%.3f, P(>=3s)=%.4f"
      % (p, exp * 1e3, p, p * p))

ki, kv, kc, idle = 30, 10, 3, 45
print("Dead peer: keep-alive worst = %d s; application idle timeout = %d s" % (ki + kv * kc, idle))
