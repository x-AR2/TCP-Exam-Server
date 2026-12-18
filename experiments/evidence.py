"""Extract Section 3.4 transport-layer evidence from saved experiment runs.

Usage: python3 experiments/evidence.py results -> results/evidence.md
Reads kernel.json, result.json, before/mid/after.txt, dead_peer_ss.txt, and optional capture.pcapng.
"""
import glob
import json
import os
import re
import shutil
import subprocess
import sys


def load_json(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def read_text(path, limit=300000):
    try:
        with open(path) as f:
            return f.read(limit)
    except OSError:
        return ""


def tshark_summary(pcap_path):
    tshark = shutil.which("tshark")
    if not tshark or not os.path.exists(pcap_path):
        return None
    try:
        syns = subprocess.run(
            [tshark, "-r", pcap_path, "-Y", "tcp.flags.syn==1 && tcp.flags.ack==0",
             "-T", "fields", "-e", "frame.time_relative", "-e", "ip.src", "-e", "tcp.srcport",
             "-e", "tcp.analysis.retransmission"],
            capture_output=True, text=True, timeout=20,
        ).stdout.splitlines()
        retrans = [line for line in syns if line.endswith("\t1") or "1" in line.split("\t")[3:]]
        acks = subprocess.run(
            [tshark, "-r", pcap_path, "-Y", "tcp.len>0",
             "-T", "fields", "-e", "frame.time_delta_displayed", "-e", "tcp.len", "-e", "tcp.flags.push"],
            capture_output=True, text=True, timeout=20,
        ).stdout.splitlines()
        delayed = []
        for line in acks:
            parts = line.split("\t")
            if parts and parts[0]:
                try:
                    dt = float(parts[0])
                    if 0.035 <= dt <= 0.25:
                        delayed.append(dt)
                except ValueError:
                    pass
        return {
            "syn_packets": len(syns),
            "syn_retrans": len(retrans),
            "syn_sample": retrans[:5],
            "data_packets": len(acks),
            "delayed_ack_gaps_35_250ms": len(delayed),
        }
    except (OSError, subprocess.TimeoutExpired):
        return None


def extract_ss_samples(txt, max_lines=6):
    lines = []
    in_ss = False
    for line in txt.splitlines():
        if line.startswith("$ ss -tin") or line.startswith("$ ss -tno"):
            in_ss = True
            lines.append(line)
            continue
        if line.startswith("$ ") or line.startswith("sockets:"):
            in_ss = False
        if in_ss and ("cwnd:" in line or "timer:" in line or "ESTAB" in line):
            lines.append(line.strip())
            if len(lines) >= max_lines + 1:
                break
    return lines


def main():
    root = sys.argv[1] if len(sys.argv) > 1 else "results"
    runs = sorted(glob.glob(os.path.join(root, "E*", "*", "seed1")))
    if not runs:
        sys.exit("no experiment directories found under %s" % root)

    by_exp = {}
    for d in runs:
        exp, name = d.split(os.sep)[-3:-1]
        by_exp.setdefault(exp, []).append((name, d))

    out = ["# Transport-Layer Evidence Summary (Section 3.4)", ""]

    # 1 & 2. Listen backlog, accept queue, SYN queue
    out.append("## 1-2. Listen Backlog, Accept Queue & SYN Queue (E2)")
    for name, d in by_exp.get("E2", []):
        k = load_json(os.path.join(d, "kernel.json")) or {}
        r = load_json(os.path.join(d, "result.json")) or {}
        srv_n = (k.get("nstat") or {}).get("srv", {})
        ov = srv_n.get("TcpExtListenOverflows", 0)
        dr = srv_n.get("TcpExtListenDrops", 0)
        sr = srv_n.get("TcpExtTCPSynRetrans", 0)
        line = "- `%s`: ListenOverflows=%s, ListenDrops=%s, TCPSynRetrans=%s, syn_recv_peak=%s, setup_p95=%.3fs, >0.9s=%s, >2.9s=%s" % (
            name, ov, dr, sr, k.get("syn_recv_peak", "n/a"),
            r.get("setup_p95", 0), r.get("setup_over_0.9s", 0), r.get("setup_over_2.9s", 0),
        )
        pc = tshark_summary(os.path.join(d, "capture.pcapng"))
        if pc:
            line += " | pcap: syns=%d, syn_retrans=%d" % (pc["syn_packets"], pc["syn_retrans"])
        out.append(line)
    out.append("")

    # 3 & 8. TIME_WAIT, tcp_fin_timeout, port exhaustion, connection reuse
    out.append("## 3 & 8. TIME_WAIT, tcp_fin_timeout & Connection Reuse (E4)")
    for name, d in by_exp.get("E4", []):
        k = load_json(os.path.join(d, "kernel.json")) or {}
        r = load_json(os.path.join(d, "result.json")) or {}
        tw = k.get("time_wait_peak", {})
        out.append("- `%s`: connects=%s, TIME_WAIT_peak=%s, SAVE_p99=%.3fs, errors=%s, timeouts=%s" % (
            name, r.get("connects", 0), tw, r.get("SAVE_p99", 0), r.get("errors", 0), r.get("timeouts", 0),
        ))
    out.append("")

    # 4 & 7. Keep-alive vs heartbeat, congestion control & loss
    out.append("## 4 & 7. Keep-Alive vs Heartbeat & Loss/Congestion Control (E6, E8)")
    for exp in ("E6", "E8"):
        for name, d in by_exp.get(exp, []):
            k = load_json(os.path.join(d, "kernel.json")) or {}
            r = load_json(os.path.join(d, "result.json")) or {}
            srv_n = (k.get("nstat") or {}).get("srv", {})
            out.append("- `%s/%s`: RetransSegs=%s, TCPTimeouts=%s, GET_PAPER_p50=%.3fs, SAVE_p99=%.3fs, jain=%.3f" % (
                exp, name, srv_n.get("TcpRetransSegs", 0), srv_n.get("TcpExtTCPTimeouts", 0),
                r.get("GET_PAPER_p50", 0), r.get("SAVE_p99", 0), r.get("jain", 0),
            ))
            dp = read_text(os.path.join(d, "dead_peer_ss.txt"), limit=20000)
            if dp:
                keepalives = re.findall(r"timer:\(keepalive,[^)]+\)", dp)
                out.append("  - `dead_peer_ss.txt` keepalive timer observations: %d samples (e.g. %s)" % (
                    len(keepalives), ", ".join(keepalives[:3]) if keepalives else "none",
                ))
            ss_mid = extract_ss_samples(read_text(os.path.join(d, "mid.txt")))
            if ss_mid:
                out.append("  - `ss` sample: `%s`" % " | ".join(ss_mid[:3]))
    out.append("")

    # 5. Nagle & Delayed ACK
    out.append("## 5. Nagle's Algorithm & Delayed ACK (E3)")
    for name, d in by_exp.get("E3", []):
        r = load_json(os.path.join(d, "result.json")) or {}
        line = "- `%s`: SAVE_p50=%.3fms, SAVE_p99=%.3fms, SUBMIT_p99=%.3fms" % (
            name, r.get("SAVE_p50", 0) * 1000, r.get("SAVE_p99", 0) * 1000, r.get("SUBMIT_p99", 0) * 1000,
        )
        pc = tshark_summary(os.path.join(d, "capture.pcapng"))
        if pc:
            line += " | pcap: data_pkts=%d, gaps_35_250ms=%d" % (
                pc["data_packets"], pc["delayed_ack_gaps_35_250ms"],
            )
        out.append(line)
    out.append("")

    # E7 Security hardening
    out.append("## Security Hardening & Side Effects (E7)")
    for name, d in by_exp.get("E7", []):
        k = load_json(os.path.join(d, "kernel.json")) or {}
        r = load_json(os.path.join(d, "result.json")) or {}
        srv_n = (k.get("nstat") or {}).get("srv", {})
        out.append("- `%s`: atk_mode=%s, syn_recv_peak=%s, SyncookiesSent=%s, LOGIN_p95=%.3fs, login_failed=%s, busy_rejects=%s" % (
            name, k.get("atk_mode", "none"), k.get("syn_recv_peak", "n/a"),
            srv_n.get("TcpExtSyncookiesSent", 0), r.get("LOGIN_p95", 0),
            r.get("login_failed", 0), r.get("busy_rejects", 0),
        ))
    out.append("")

    out_path = os.path.join(root, "evidence.md")
    with open(out_path, "w") as f:
        f.write("\n".join(out))
    print("written", out_path)


if __name__ == "__main__":
    main()
