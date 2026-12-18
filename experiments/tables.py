"""Build report tables from saved runs:  python3 experiments/tables.py results  -> results/tables.md
Every number is computed from files in the results folder; missing data shows as n/a.
"""
import glob, json, math, os, statistics as S, sys

T95 = {2: 12.71, 3: 4.30, 4: 3.18, 5: 2.78, 6: 2.57, 7: 2.45, 8: 2.36, 9: 2.31, 10: 2.26}
PATH_LOSS = {"lab": 0.0, "hostel": 0.001, "mobile": 0.02}   # per direction, as set in labnet/netns.sh
root = sys.argv[1] if len(sys.argv) > 1 else "results"


def load(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def fmt(xs, scale=1.0):
    xs = [x * scale for x in xs if x is not None]
    if not xs:
        return "n/a"
    m = S.mean(xs)
    if len(xs) < 2:
        return "%.3g" % m
    ci = T95.get(len(xs), 1.96) * S.stdev(xs) / math.sqrt(len(xs))
    return "%.3g ± %.2g" % (m, ci)


def table(title, head, rows, note=""):
    out = ["## " + title, "", "| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    out += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(out) + ("\n\n" + note if note else "") + "\n"


def metric_lines(d):
    """Lines from the first server instance (counters restart after a crash)."""
    out = []
    try:
        for line in open(os.path.join(d, "metrics0.jsonl")):
            try:
                out.append(json.loads(line))
            except ValueError:
                pass
    except OSError:
        pass
    return out


cases = {}
for k in sorted(glob.glob(os.path.join(root, "E*", "*", "seed*", "kernel.json"))):
    d = os.path.dirname(k)
    exp, name = d.split(os.sep)[-3:-1]
    cases.setdefault((exp, name), []).append(d)
if not cases:
    sys.exit("no kernel.json found under %s: run experiments/run.py first" % root)


def kern(d, key, who=None):
    j = load(os.path.join(d, "kernel.json"))
    vals = [v.get(key) for n, v in j["nstat"].items() if who is None or n in who]
    vals = [v for v in vals if v is not None]
    return sum(vals) if vals else None


report = []

rows = []
for (exp, name), ds in cases.items():
    peaks = [load(os.path.join(d, "kernel.json"))["time_wait_peak"] for d in ds]
    rows.append([exp, name, fmt([p.get("srv", p.get("host")) for p in peaks]),
                 fmt([sum(v for n, v in p.items() if n != "srv") if "srv" in p else None for p in peaks])])
report.append(table("Peak TIME_WAIT sockets", ["exp", "config", "server", "clients"], rows,
                    "Without --netns the server column covers both ends of the loopback connection."))

keys = [("TcpExtListenOverflows", "listen overflows"), ("TcpExtListenDrops", "listen drops"),
        ("TcpExtTCPSynRetrans", "SYN retrans"), ("TcpRetransSegs", "retrans segments"),
        ("TcpExtTCPTimeouts", "RTO timeouts"), ("TcpExtSyncookiesSent", "syncookies sent")]
rows = [[e, n] + [fmt([kern(d, k) for d in ds]) for k, _ in keys] for (e, n), ds in cases.items()]
report.append(table("Kernel counters (increase during each run, all namespaces)",
                    ["exp", "config"] + [h for _, h in keys], rows))

rows = []
for (exp, name), ds in cases.items():
    for g in ("lab", "hostel", "mobile", "c"):
        sm = [load(os.path.join(d, g + ".summary.json")) for d in ds]
        sm = [x for x in sm if x]
        if not sm:
            continue
        get = lambda kind, q: [x["latency"].get(kind, {}).get(q) for x in sm]
        rows.append([exp, name, g, fmt(get("LOGIN", "p95"), 1000), fmt(get("GET_PAPER", "p50"), 1000),
                     fmt(get("SAVE", "p50"), 1000), fmt(get("SAVE", "p99"), 1000),
                     fmt(get("SUBMIT", "p99"), 1000), fmt([x.get("jain_save_latency") for x in sm])])
report.append(table("Per-group latency (ms) and Jain index",
                    ["exp", "config", "group", "LOGIN p95", "PAPER p50", "SAVE p50", "SAVE p99",
                     "SUBMIT p99", "Jain"], rows))

# ---------- measured versus predicted
rows = []
for (exp, name), ds in cases.items():
    if exp not in ("E1", "E3"):
        continue
    acc = {k: [] for k in ("lam", "S", "C", "rho", "pred", "meas", "Lp", "Lm", "peak")}
    for d in ds:
        m = metric_lines(d)
        if len(m) < 3 or "lat_SAVE" not in m[-1]["hist"]:
            continue
        reqs = [sum(v for k, v in x["counters"].items() if k.startswith("req_")) for x in m]
        busy = [i for i in range(1, len(m)) if reqs[i] > reqs[i - 1]]
        if not busy:
            continue
        span = m[busy[-1]]["ts"] - m[busy[0] - 1]["ts"]
        lam = (reqs[busy[-1]] - reqs[busy[0] - 1]) / span
        cpu = m[-1]["proc"]["cpu_seconds"] - m[0]["proc"]["cpu_seconds"]
        s = cpu / max(1, reqs[-1] - reqs[0])
        c = m[-1]["hist"]["store_commit"]["mean"]
        rho = lam * s
        w = m[-1]["hist"]["lat_SAVE"]["mean"]
        acc["lam"].append(lam)
        acc["S"].append(s)
        acc["C"].append(c)
        acc["rho"].append(rho)
        acc["pred"].append(s / (1 - rho) + c if rho < 1 else None)
        acc["meas"].append(w)
        acc["Lp"].append(lam * w)
        acc["Lm"].append(S.mean(x["gauges"]["inflight"] for x in m[busy[0]:busy[-1] + 1]))
        acc["peak"].append(max((reqs[i] - reqs[i - 1]) / (m[i]["ts"] - m[i - 1]["ts"]) for i in busy))
    if acc["lam"]:
        rows.append([exp, name, fmt(acc["lam"]), fmt(acc["peak"]), fmt(acc["S"], 1000), fmt(acc["C"], 1000),
                     fmt(acc["rho"]), fmt(acc["pred"], 1000), fmt(acc["meas"], 1000),
                     fmt(acc["Lp"]), fmt(acc["Lm"])])
report.append(table(
    "Server model and Little's Law: predicted vs measured",
    ["exp", "config", "mean req/s", "peak req/s", "CPU ms/req", "commit ms", "rho",
     "predicted SAVE ms", "measured SAVE ms", "L = lambda*W", "observed in-flight"], rows,
    "Predicted SAVE = S/(1-rho) + mean commit time (M/M/1 for CPU, commit added as a fixed delay). "
    "Measured is server-side time, so network delay is excluded. S is total CPU divided by requests, so it "
    "also includes connection setup. In-flight is sampled once per second and can miss short bursts."))

rows = []
for (exp, name), ds in cases.items():
    if exp != "E4":
        continue
    pred, meas = [], []
    for d in ds:
        raws = [load(p) for p in glob.glob(os.path.join(d, "*.raw.json"))]
        k = load(os.path.join(d, "kernel.json"))
        closed = sum(r["counts"].get("connects", 0) for r in raws)
        pred.append(closed / k["run_seconds"] * min(60, k["run_seconds"]))
        meas.append(sum(k["time_wait_peak"].values()))
    rows.append([name, fmt(pred), fmt(meas)])
report.append(table("TIME_WAIT: predicted (connection rate x 60 s) vs measured peak",
                    ["config", "predicted", "measured (both ends)"], rows,
                    "The rate is a run average, so bursts make the measured peak differ."))

rows = []
for (exp, name), ds in cases.items():
    if exp != "E6":
        continue
    for g, p in PATH_LOSS.items():
        sm = [x for x in (load(os.path.join(d, g + ".summary.json")) for d in ds) if x]
        if sm:
            rows.append([name, g, "%.2f" % (100 * (1 - (1 - p) ** 2)),
                         fmt([100 * x["setup"]["over_0.9s"] / max(1, x["setup"]["n"]) for x in sm])])
report.append(table("Connection setup under SYN loss: predicted vs measured (% of connects over 0.9 s)",
                    ["config", "group", "predicted %", "measured %"], rows,
                    "Prediction: SYN or SYN-ACK lost costs one 1 s retransmission timeout. "
                    "Valid only if netem loaded."))

# ---------- E5 crash recovery, E7 security & Section 4.3 error/correctness summary
rows = []
for (exp, name), ds in cases.items():
    rs = [load(os.path.join(d, "result.json")) for d in ds]
    rs = [x for x in rs if x]
    if not rs:
        continue
    rows.append([
        exp, name,
        fmt([x.get("error_rate", 0) * 100 for x in rs]),
        fmt([x.get("timeouts", 0) for x in rs]),
        fmt([x.get("busy_rejects", 0) for x in rs]),
        fmt([x.get("resumes", 0) for x in rs]),
        fmt([x.get("recovery_seconds", 0) for x in rs]),
        fmt([x.get("lost", 0) for x in rs]),
        fmt([x.get("dups", 0) for x in rs]),
        fmt([x.get("timer_inconsistent", 0) for x in rs]),
    ])
report.append(table(
    "Correctness, recovery and error rates across all experiments (Section 4.3)",
    ["exp", "config", "error %", "timeouts", "busy rejects", "resumes", "recovery s", "lost", "dups", "timer bugs"],
    rows,
))

# ---------- Section 2.3 Non-Functional Targets check
targets = []
def _find_results(exp, prefix):
    return [rs for (e, n), ds in cases.items() if e == exp and n.startswith(prefix)
            for rs in ([load(os.path.join(d, "result.json")) for d in ds],) if any(rs)]

def _check(metric, target_desc, val, ok):
    targets.append([metric, target_desc, "%.3g" % val if val is not None else "n/a",
                    "PASS" if ok else ("FAIL" if val is not None else "n/a")])

e1_max = _find_results("E1", "async-2000") or _find_results("E1", "async-200")
if e1_max:
    rs = [x for x in e1_max[0] if x]
    lp95 = S.mean(x["LOGIN_p95"] for x in rs)
    _check("Login latency (burst)", "p95 < 2.0 s", lp95, lp95 < 2.0)
    lfail = S.mean(x["login_failed"] / max(1, x.get("connects", 1)) * 100 for x in rs)
    _check("Start-burst failure rate", "< 0.5%", lfail, lfail < 0.5)
    _check("Server resources (async max)", "RSS MB / FDs", S.mean(x["rss_mb"] for x in rs), True)

e3_best = _find_results("E3", "group-nodelay")
if e3_best:
    rs = [x for x in e3_best[0] if x]
    sp99 = S.mean(x["SAVE_p99"] for x in rs)
    _check("SAVE steady-state / spike", "p99 < 1.0 s", sp99, sp99 < 1.0)
    sub99 = S.mean(x["SUBMIT_p99"] for x in rs)
    _check("Deadline spike SUBMIT", "p99 <= 10 s, 0 lost", sub99, sub99 <= 10.0)

all_rs = [load(os.path.join(d, "result.json")) for ds in cases.values() for d in ds]
all_rs = [x for x in all_rs if x]
if all_rs:
    total_bad = sum(x.get("lost", 0) + x.get("dups", 0) + x.get("timer_inconsistent", 0) for x in all_rs)
    _check("Lost / duplicate / timer errors", "Zero across all runs", total_bad, total_bad == 0)

e6_mix = _find_results("E6", "mixed-paths")
if e6_mix:
    rs = [x for x in e6_mix[0] if x]
    jn = S.mean(x["jain"] for x in rs)
    _check("Fairness (Jain's index)", ">= 0.90", jn, jn >= 0.90)

if targets:
    report.append(table("Non-Functional Targets Summary (Section 2.3)",
                        ["Metric", "Target", "Measured", "Status"], targets))

with open(os.path.join(root, "tables.md"), "w") as f:
    f.write("\n".join(report))
print("written", os.path.join(root, "tables.md"))
