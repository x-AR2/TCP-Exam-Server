"""Run experiments and tabulate mean and 95% CI.

  python3 experiments/run.py --quick                  # smoke run on loopback, no root
  sudo python3 experiments/run.py --netns E2 E3       # emulated lab, full size, 5 seeds
NOTE: the "mobile/hostel/lab" paths, netns isolation, sysctls and offline link tests only apply with --netns.
Simplification: with --netns, --clients is split 50/30/20 over the three groups.
"""
import argparse, csv, json, math, os, shutil, signal, socket, statistics as S, subprocess, sys, time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from loadgen.__main__ import summarise, jain          # noqa: E402
from loadgen.client import Stats                      # noqa: E402
from loadgen.audit import audit                       # noqa: E402

T95 = {2: 12.71, 3: 4.30, 4: 3.18, 5: 2.78, 6: 2.57, 7: 2.45, 8: 2.36, 9: 2.31, 10: 2.26}
GROUPS = (("lab", 0.5), ("hostel", 0.3), ("mobile", 0.2))


def matrix(quick, fast=False, clients=0):
    n = clients or (200 if quick else (400 if fast else 2000))
    if quick:
        ramp = [50, 200]
    elif fast:
        ramp = sorted({50, max(50, n // 3), n, max(n, 500)})
    else:
        ramp = [100, 500, 1000, 2000]
    c = []

    def add(exp, name, server="async", sa=None, la=None, sysctl=None, client_sysctl=None,
            crash=False, offline=None, atk=False, multi_ip=False, capture=False):
        sa_eff = dict(sa or {})
        if fast and "paper-kb" not in sa_eff:
            sa_eff["paper-kb"] = 10
        c.append(dict(
            exp=exp, name=name, server=server, sa=sa_eff,
            la=dict({"clients": n}, **(la or {})),
            sysctl=sysctl or {}, client_sysctl=client_sysctl or {},
            crash=crash, offline=offline, atk=atk, multi_ip=multi_ip, capture=capture,
        ))

    for s in ("threaded", "async"):
        for k in ramp:
            add("E1", "%s-%d" % (s, k), s, la={"clients": k})

    e2_arrs = [2] if quick else ([2, 10] if fast else [10, 60])
    for arr in e2_arrs:
        for b in (16, 128, 1024):
            add("E2", "arr%d-backlog%d" % (arr, b), sa={"backlog": b, "conn-setup-cost-ms": 2},
                la={"arrival": arr}, sysctl={"net.core.somaxconn": b}, capture=(b == 16))
    for syn_b in (16, 1024):
        add("E2", "synbacklog%d" % syn_b, sa={"backlog": 1024, "conn-setup-cost-ms": 2},
            la={"arrival": 2 if (quick or fast) else 10},
            sysctl={"net.core.somaxconn": 1024, "net.ipv4.tcp_max_syn_backlog": syn_b},
            capture=(syn_b == 16))

    for fl in ("group", "per_save"):
        for nd in (True, False):
            add("E3", "%s-%s" % (fl, "nodelay" if nd else "nagle"), sa={"flush": fl, "nodelay": nd},
                la={"nagle": not nd}, capture=True)

    add("E4", "persistent", capture=True)
    for who in ("server", "client"):
        add("E4", "per-request-%s-closes" % who, la={"per-request": True, "closer": who, "save-interval": 5},
            capture=(who == "server"))
    for ft in (10, 60):
        add("E4", "fin-timeout-%d" % ft,
            la={"per-request": True, "closer": "server", "save-interval": 5},
            sysctl={"net.ipv4.tcp_fin_timeout": ft})
    add("E4", "port-exhaust-single-ip",
        la={"per-request": True, "closer": "client", "save-interval": 2},
        client_sysctl={"net.ipv4.ip_local_port_range": "32768 33067"})
    add("E4", "port-exhaust-multi-ip",
        la={"per-request": True, "closer": "client", "save-interval": 2},
        client_sysctl={"net.ipv4.ip_local_port_range": "32768 33067"}, multi_ip=True)

    add("E5", "flaky5-crash", la={"flaky": 0.05}, crash=True)
    add("E5", "storm-with-backoff", la={"flaky": 0.3}, crash=True)
    add("E5", "storm-no-backoff", la={"flaky": 0.3, "no-backoff": True}, crash=True)

    add("E6", "mixed-paths", sa={"keepalive-idle": 30}, la={"flaky": 0.1}, capture=True)
    add("E6", "dead-peer-mobile-offline", sa={"keepalive-idle": 15, "keepalive-interval": 5, "keepalive-count": 3,
                                              "idle-timeout": 45},
        la={"flaky": 0.05}, offline="mobile", capture=True)

    add("E7", "slow-weak-timeouts", sa={"unauth-timeout": 600, "frame-timeout": 600, "max-conns": n + 50},
        la={"slow": n // 4})
    add("E7", "slow-defended", sa={"max-conns": n + 50}, la={"slow": n // 4})
    add("E7", "nat-strict-ip-limit", sa={"ip-max-conns": 20, "ip-rate": 5, "ip-burst": 20})
    add("E7", "nat-friendly-limit")
    for cookies in (0, 1):
        add("E7", "synflood-cookies%d" % cookies,
            sysctl={"net.ipv4.tcp_syncookies": cookies, "net.ipv4.tcp_max_syn_backlog": 64},
            atk=True, capture=True)

    pkb = 50 if fast else 200
    for buf in (16384, 0, 262144):
        add("E8", "sndbuf%d" % buf, sa={"sndbuf": buf, "paper-kb": pkb}, capture=(buf == 16384))
    for cc in ("cubic", "reno"):
        add("E8", "cc-" + cc, sa={"cc": cc, "paper-kb": pkb}, capture=True)
    return c


def flags(d):
    out = []
    for k, v in d.items():
        if v is True:
            out.append("--" + k)
        elif v is False:
            if k == "nodelay":
                out.append("--no-nodelay")
        else:
            out += ["--" + k, str(v)]
    return out


def ns(netns, name):
    return ["ip", "netns", "exec", name] if netns else []


def sh(cmd):
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=20).stdout
    except (OSError, subprocess.TimeoutExpired):
        return ""


def namespaces(netns):
    return ["srv", "lab", "hostel", "mobile"] if netns else ["host"]


def socket_count(netns, name, state):
    return len(sh(ns(netns, name) + ["ss", "-Htan", "state", state]).splitlines())


def time_wait(netns, name):
    return socket_count(netns, name, "time-wait")


def nstat(netns, name):
    out = {}
    for line in sh(ns(netns, name) + ["nstat", "-asz"]).splitlines():
        p = line.split()
        if len(p) >= 2 and not line.startswith("#"):
            out[p[0]] = int(float(p[1]))
    return out


def _get_sysctl(netns, name, key):
    out = sh(ns(netns, name) + ["sysctl", "-n", key]).strip()
    return out


def _set_sysctl(netns, name, key, val):
    r = subprocess.run(ns(netns, name) + ["sysctl", "-w", "%s=%s" % (key, val)], capture_output=True)
    if r.returncode:
        print("   WARNING: could not set %s on %s" % (key, name))


def _start_capture(o, d, iface):
    if not o.pcap:
        return None
    cap_bin = shutil.which("dumpcap") or shutil.which("tshark")
    if not cap_bin:
        print("   WARNING: neither dumpcap nor tshark found, skipping pcap")
        return None
    pcap_path = os.path.join(d, "capture.pcapng")
    cmd = ns(o.netns, "srv") + [cap_bin, "-i", iface, "-f", "tcp port 5000", "-s", "128", "-w", pcap_path]
    try:
        return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except OSError:
        return None


def _ensure_multi_ips(netns, g):
    if not netns:
        return "127.0.0.1,127.0.0.2,127.0.0.3,127.0.0.4"
    base = {"lab": "10.0.1", "hostel": "10.0.2", "mobile": "10.0.3"}.get(g)
    if not base:
        return ""
    ips = []
    for last in (1, 2, 3, 4):
        ip = "%s.%d" % (base, last)
        if last > 1:
            subprocess.run(ns(True, g) + ["ip", "addr", "add", ip + "/24", "dev", "eth0"],
                           capture_output=True)
        ips.append(ip)
    return ",".join(ips)


def _start_atk(o, d, duration):
    if not o.netns:
        return None, "skipped_no_netns"
    if o.syn_flood_cmd:
        cmd = ns(True, "atk") + ["bash", "-c", o.syn_flood_cmd]
        p = subprocess.Popen(cmd, stdout=open(os.path.join(d, "atk.log"), "w"), stderr=subprocess.STDOUT)
        return p, "custom_cmd"
    hping = shutil.which("hping3")
    if hping:
        cmd = ns(True, "atk") + [hping, "-S", "-p", "5000", "-i", "u500", "10.0.0.1"]
        p = subprocess.Popen(cmd, stdout=open(os.path.join(d, "atk.log"), "w"), stderr=subprocess.STDOUT)
        return p, "hping3"
    nping = shutil.which("nping")
    if nping:
        cmd = ns(True, "atk") + [nping, "--tcp", "-p", "5000", "--flags", "syn",
                                 "--rate", "2000", "-c", str(int(duration * 2000)), "10.0.0.1"]
        p = subprocess.Popen(cmd, stdout=open(os.path.join(d, "atk.log"), "w"), stderr=subprocess.STDOUT)
        return p, "nping"
    return None, "no_syn_tool_installed"


def rep(c, seed, o, out):
    d = os.path.join(out, c["exp"], c["name"], "seed%d" % seed)
    rpath = os.path.join(d, "result.json")
    if o.skip_done and os.path.exists(rpath):
        try:
            with open(rpath) as f:
                return json.load(f)
        except (OSError, ValueError):
            pass
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    host = "10.0.0.1" if o.netns else "127.0.0.1"
    duration = o.duration or (25 if o.quick else (30 if o.fast else 180))
    saved_srv_sysctl = {}
    saved_cli_sysctl = {}
    if o.netns:
        for k, v in c["sysctl"].items():
            saved_srv_sysctl[k] = _get_sysctl(True, "srv", k)
            _set_sysctl(True, "srv", k, v)
        for k, v in c["client_sysctl"].items():
            for g, _ in GROUPS:
                saved_cli_sysctl[(g, k)] = _get_sysctl(True, g, k)
                _set_sysctl(True, g, k, v)

    db = os.path.join(d, "exam.db")
    base = [sys.executable, "-m", "examserver.server_" + c["server"], "--port", "5000", "--db-path", db,
            "--exam-duration", str(duration), "--max-conns", "6000"]

    def start(i, fresh):
        args = base + flags(c["sa"]) + ["--metrics-path", os.path.join(d, "metrics%d.jsonl" % i)]
        p = subprocess.Popen(ns(o.netns, "srv") + args + (["--fresh"] if fresh else []), cwd=ROOT,
                             stdout=open(os.path.join(d, "server%d.log" % i), "w"), stderr=subprocess.STDOUT)
        time.sleep(1.0)
        if p.poll() is not None:
            sys.exit("server failed to start, see " + d)
        return p

    def snap(tag):
        with open(os.path.join(d, tag), "w") as f:
            for cmd in (["nstat", "-asz"], ["ss", "-s"], ["ss", "-tin"], ["ss", "-tno"]):
                f.write("$ %s\n%s\n" % (" ".join(cmd), sh(ns(o.netns, "srv") + cmd)[:200000]))
            f.write(sh(ns(o.netns, "srv") + ["cat", "/proc/net/sockstat"]))

    if c["exp"] == "E4":                       # let TIME_WAIT from the previous run expire
        for _ in range(70):
            if sum(time_wait(o.netns, x) for x in namespaces(o.netns)) < 20:
                break
            time.sleep(1)

    cap = _start_capture(o, d, "eth0" if o.netns else "lo") if (o.pcap and (c["capture"] or o.pcap_all)) else None
    before = {x: nstat(o.netns, x) for x in namespaces(o.netns)}
    tw_peak = {x: 0 for x in before}
    syn_recv_peak = 0
    server = start(0, True)
    snap("before.txt")

    atk_proc = None
    atk_mode = "none"
    if c["atk"]:
        atk_proc, atk_mode = _start_atk(o, d, duration)

    arrival = 8 if o.quick else (6 if o.fast else 60)
    la = {"arrival": arrival,
          "save-interval": 6 if (o.quick or o.fast) else 30,
          "hb-interval": 5 if (o.quick or o.fast) else 15}
    la.update(c["la"])
    total = la.pop("clients")
    parts = ([(g, int(total * f)) for g, f in GROUPS] if o.netns else [("c", total)])
    gens = []
    for i, (g, k) in enumerate(parts):
        a = dict(la, clients=k, group=g, host=host, seed=seed * 10 + i, out=os.path.join(d, g))
        if c["multi_ip"]:
            a["source-ips"] = _ensure_multi_ips(o.netns, g)
        if "slow" in a:
            a["slow"] = a["slow"] if i == 0 else 0
        gens.append(subprocess.Popen(ns(o.netns, g) + [sys.executable, "-m", "loadgen"] + flags(a), cwd=ROOT,
                                     stdout=subprocess.DEVNULL, stderr=open(os.path.join(d, g + ".err"), "w")))

    t0 = time.monotonic()
    crashed = False
    recovery_seconds = 0.0
    offline_done = False
    online_done = False
    offline_t0 = None
    dead_peer_fh = open(os.path.join(d, "dead_peer_ss.txt"), "w") if (c["offline"] and o.netns) else None

    try:
        while any(g.poll() is None for g in gens):
            time.sleep(1)
            for x in tw_peak:
                tw_peak[x] = max(tw_peak[x], time_wait(o.netns, x))
            syn_recv_peak = max(syn_recv_peak, socket_count(o.netns, "srv", "syn-recv"))
            elapsed = time.monotonic() - t0
            if elapsed > duration * 0.5 and not os.path.exists(os.path.join(d, "mid.txt")):
                snap("mid.txt")
                if c["crash"]:
                    t_kill = time.monotonic()
                    server.send_signal(signal.SIGKILL)
                    server.wait()
                    time.sleep(2)
                    server = start(1, False)
                    recovery_seconds = time.monotonic() - t_kill
                    crashed = True
            if c["offline"] and o.netns:
                if not offline_done and elapsed > duration * 0.35:
                    subprocess.run(["bash", os.path.join(ROOT, "labnet", "netns.sh"), "offline", c["offline"]],
                                   check=False)
                    offline_done = True
                    offline_t0 = time.monotonic()
                if offline_done and not online_done:
                    dead_peer_fh.write("--- t=%.1f ---\n%s\n" % (
                        time.monotonic() - offline_t0, sh(ns(True, "srv") + ["ss", "-tno"])[:100000]))
                    if time.monotonic() - offline_t0 > (12 if (o.quick or o.fast or duration <= 45) else 55):
                        subprocess.run(["bash", os.path.join(ROOT, "labnet", "netns.sh"), "online", c["offline"]],
                                       check=False)
                        online_done = True
            if elapsed > duration + 400:
                for g in gens:
                    g.kill()
        if offline_done and not online_done and o.netns:
            subprocess.run(["bash", os.path.join(ROOT, "labnet", "netns.sh"), "online", c["offline"]], check=False)
        snap("after.txt")
        delta = {}
        for x in before:
            now = nstat(o.netns, x)
            delta[x] = {k: v - before[x].get(k, 0) for k, v in now.items()}
            tw_peak[x] = max(tw_peak[x], time_wait(o.netns, x))
        with open(os.path.join(d, "kernel.json"), "w") as f:
            json.dump({
                "nstat": delta,
                "time_wait_peak": tw_peak,
                "syn_recv_peak": syn_recv_peak,
                "atk_mode": atk_mode,
                "run_seconds": time.monotonic() - t0,
            }, f)
    finally:
        if dead_peer_fh:
            dead_peer_fh.close()
        if atk_proc:
            atk_proc.terminate()
            try:
                atk_proc.wait(5)
            except subprocess.TimeoutExpired:
                atk_proc.kill()
        if cap:
            cap.terminate()
            try:
                cap.wait(5)
            except subprocess.TimeoutExpired:
                cap.kill()
        server.send_signal(signal.SIGTERM)
        try:
            server.wait(20)
        except subprocess.TimeoutExpired:
            server.kill()
        if o.netns:
            for k, v in saved_srv_sysctl.items():
                if v:
                    _set_sysctl(True, "srv", k, v)
            for (g, k), v in saved_cli_sysctl.items():
                if v:
                    _set_sysctl(True, g, k, v)

    st, ledgers = Stats(), []
    for g, _ in parts:
        raw = os.path.join(d, g + ".raw.json")
        if not os.path.exists(raw):
            print("   load generator %s failed, see %s" % (g, d))
            return None
        with open(raw) as f:
            r = json.load(f)
        st.lat += r["lat"]
        st.setup += r["setup"]
        for k, v in r["counts"].items():
            st.inc(k, v)
        ledgers.append(os.path.join(d, g + ".ledger.json"))
    s = summarise(st)
    res = audit(db, ledgers)
    total_reqs = len(st.lat)
    err_count = sum(v for k, v in st.count.items() if k.startswith("err_"))
    timeout_count = sum(v for k, v in st.count.items()
                        if k.startswith("neterr_") and "Timeout" in k)
    busy_count = sum(v for k, v in st.count.items() if k.startswith("busy_"))
    row = {
        "lost": res["lost_saves"] + res["lost_submits"],
        "dups": res["duplicates"],
        "crashed": int(crashed),
        "recovery_seconds": recovery_seconds,
        "timer_inconsistent": st.count.get("timer_inconsistent", 0),
        "jain": s["jain_save_latency"] or 0,
        "setup_p95": s["setup"]["p95"] or 0,
        "setup_over_0.9s": s["setup"]["over_0.9s"],
        "setup_over_2.9s": s["setup"]["over_2.9s"],
        "connects": st.count.get("connects", 0),
        "resumes": st.count.get("resumes", 0),
        "login_failed": st.count.get("login_failed", 0),
        "submit_failed": st.count.get("submit_failed", 0),
        "retries": st.count.get("retries", 0),
        "errors": err_count,
        "timeouts": timeout_count,
        "busy_rejects": busy_count,
        "error_rate": (err_count + timeout_count) / max(1, total_reqs + err_count + timeout_count),
        "syn_recv_peak": syn_recv_peak,
    }
    for k in ("LOGIN", "GET_PAPER", "SAVE", "SUBMIT"):
        v = s["latency"].get(k, {})
        for q in ("p50", "p95", "p99"):
            row["%s_%s" % (k, q)] = v.get(q, 0)
    peak = {"rss_mb": 0, "fds": 0, "threads": 0, "cpu_seconds": 0}
    for f in os.listdir(d):
        if f.startswith("metrics"):
            with open(os.path.join(d, f)) as mf:
                for line in mf:
                    try:
                        proc = json.loads(line)["proc"]
                    except ValueError:
                        continue
                    for k in peak:
                        peak[k] = max(peak[k], proc.get(k) or 0)
    row.update(peak)
    with open(os.path.join(d, "result.json"), "w") as f:
        json.dump(row, f, indent=1)
    return row


def _write_summary(csv_path, table):
    with open(csv_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["experiment", "config", "metric", "mean", "ci95", "n"])
        w.writerows(table)


def _rebuild_all_summary(out_root):
    import glob
    grouped = {}
    for p in sorted(glob.glob(os.path.join(out_root, "E*", "*", "seed*", "result.json"))):
        parts = p.split(os.sep)
        exp, cfg = parts[-4], parts[-3]
        try:
            with open(p) as f:
                grouped.setdefault((exp, cfg), []).append(json.load(f))
        except (OSError, ValueError):
            pass
    table = []
    for (exp, cfg), rows in sorted(grouped.items()):
        for m in rows[0]:
            xs = [r[m] for r in rows if m in r]
            if not xs:
                continue
            ci = T95.get(len(xs), 1.96) * S.stdev(xs) / math.sqrt(len(xs)) if len(xs) > 1 else 0
            table.append([exp, cfg, m, S.mean(xs), ci, len(xs)])
    if table:
        _write_summary(os.path.join(out_root, "summary_all.csv"), table)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("exps", nargs="*", help="E1..E8 (default all)")
    ap.add_argument("--quick", action="store_true", help="small loopback run (no root)")
    ap.add_argument("--fast", action="store_true", help="fast netns run (400 clients, 30s, 1 rep by default)")
    ap.add_argument("--netns", action="store_true")
    ap.add_argument("--clients", type=int, default=0, help="override default client count")
    ap.add_argument("--config", default="", help="run only configs containing this substring")
    ap.add_argument("--skip-done", action="store_true", help="skip seeds that already have result.json")
    ap.add_argument("--reps", type=int)
    ap.add_argument("--duration", type=float, default=0, help="override exam duration (seconds)")
    ap.add_argument("--pcap", action="store_true", help="capture tcp port 5000 packets for selected runs")
    ap.add_argument("--pcap-all", action="store_true", help="with --pcap, capture all runs")
    ap.add_argument("--syn-flood-cmd", default="", help="command run inside atk netns for E7 SYN tests")
    ap.add_argument("--out", default=os.path.join(ROOT, "results"))
    o = ap.parse_args()
    o.out = os.path.abspath(o.out)
    reps = o.reps or (1 if (o.quick or o.fast) else 5)
    if o.netns:
        subprocess.run(["bash", os.path.join(ROOT, "labnet", "netns.sh"), "up"], check=True)
    cases = [c for c in matrix(o.quick, fast=o.fast, clients=o.clients)
             if (not o.exps or c["exp"] in o.exps) and (not o.config or o.config in c["name"])]
    print("%d configurations x %d repetitions" % (len(cases), reps))
    os.makedirs(o.out, exist_ok=True)
    table = []
    for c in cases:
        rows = [r for r in (rep(c, s, o, o.out) for s in range(1, reps + 1)) if r]
        if not rows:
            continue
        for m in rows[0]:
            xs = [r[m] for r in rows]
            ci = T95.get(len(xs), 1.96) * S.stdev(xs) / math.sqrt(len(xs)) if len(xs) > 1 else 0
            table.append([c["exp"], c["name"], m, S.mean(xs), ci, len(xs)])
        g = {m: S.mean(r[m] for r in rows) for m in rows[0]}
        print("%s %-28s save_p99=%.3f submit_p99=%.3f lost=%g dups=%g login_failed=%g" % (
            c["exp"], c["name"], g["SAVE_p99"], g["SUBMIT_p99"], g["lost"], g["dups"], g["login_failed"]), flush=True)
    name = "summary_%s.csv" % ("_".join(o.exps) or "all")
    _write_summary(os.path.join(o.out, name), table)
    _rebuild_all_summary(o.out)
    print("written", name)


if __name__ == "__main__":
    main()
