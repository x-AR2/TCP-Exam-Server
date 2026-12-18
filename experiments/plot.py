"""Plot experiment bars, server metrics time-series, and capacity model comparisons.

Usage: python3 experiments/plot.py results/summary_all.csv
"""
import csv
import glob
import json
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def plot_summary_bars(summary_csv, out):
    with open(summary_csv) as f:
        rows = list(csv.DictReader(f))
    for exp in sorted({r["experiment"] for r in rows}):
        for m in ("SAVE_p99", "SUBMIT_p99", "LOGIN_p95", "setup_over_0.9s",
                  "jain", "rss_mb", "error_rate", "recovery_seconds"):
            d = [r for r in rows if r["experiment"] == exp and r["metric"] == m]
            if not d:
                continue
            plt.figure(figsize=(8, 4))
            plt.bar([r["config"] for r in d], [float(r["mean"]) for r in d],
                    yerr=[float(r["ci95"]) for r in d], capsize=3)
            plt.xticks(rotation=30, ha="right")
            plt.ylabel(m)
            plt.title("%s: %s" % (exp, m))
            plt.tight_layout()
            plt.savefig(os.path.join(out, "%s_%s.png" % (exp, m.replace(".", ""))), dpi=150)
            plt.close()


def plot_timeseries(results_root, out):
    """Plot connections, inflight, store_queue, RSS and FDs over time for representative seed1 runs."""
    for exp in ("E1", "E3", "E5", "E7"):
        for mpath in sorted(glob.glob(os.path.join(results_root, exp, "*", "seed1", "metrics0.jsonl"))):
            cfg = mpath.split(os.sep)[-3]
            ts, conns, inflight, sq, rss, fds = [], [], [], [], [], []
            t0 = None
            with open(mpath) as f:
                for line in f:
                    try:
                        rec = json.loads(line)
                    except ValueError:
                        continue
                    if t0 is None:
                        t0 = rec["ts"]
                    ts.append(rec["ts"] - t0)
                    g = rec.get("gauges", {})
                    p = rec.get("proc", {})
                    conns.append(g.get("connections") or 0)
                    inflight.append(g.get("inflight") or 0)
                    sq.append(g.get("store_queue") or 0)
                    rss.append(p.get("rss_mb") or 0)
                    fds.append(p.get("fds") or 0)
            if len(ts) < 2:
                continue
            fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(8, 5), sharex=True)
            ax1.plot(ts, conns, label="connections")
            ax1.plot(ts, inflight, label="inflight")
            ax1.plot(ts, sq, label="store_queue")
            ax1.set_ylabel("count")
            ax1.legend(loc="upper right")
            ax1.set_title("%s/%s time-series (seed1)" % (exp, cfg))
            ax2.plot(ts, rss, label="RSS (MB)")
            ax2.plot(ts, fds, label="Open FDs")
            ax2.set_xlabel("elapsed (s)")
            ax2.set_ylabel("resources")
            ax2.legend(loc="upper right")
            plt.tight_layout()
            plt.savefig(os.path.join(out, "ts_%s_%s.png" % (exp, cfg)), dpi=150)
            plt.close()


def plot_latency_cdf(results_root, out):
    """Plot SAVE latency CDF for E3 (Nagle vs TCP_NODELAY) and E6 (mixed paths)."""
    for exp in ("E3", "E6", "E8"):
        plt.figure(figsize=(8, 4))
        plotted = False
        for raw_path in sorted(glob.glob(os.path.join(results_root, exp, "*", "seed1", "*.raw.json"))):
            cfg = raw_path.split(os.sep)[-3]
            grp = os.path.basename(raw_path).replace(".raw.json", "")
            with open(raw_path) as f:
                raw = json.load(f)
            xs = sorted(l * 1000.0 for _, k, l in raw.get("lat", []) if k == "SAVE")
            if len(xs) < 5:
                continue
            ys = [(i + 1) / len(xs) for i in range(len(xs))]
            plt.plot(xs, ys, label="%s (%s)" % (cfg, grp))
            plotted = True
        if plotted:
            plt.xlabel("SAVE latency (ms)")
            plt.ylabel("CDF")
            plt.title("%s: SAVE latency CDF (seed1)" % exp)
            plt.legend(fontsize=7, loc="lower right")
            plt.grid(True, alpha=0.3)
            plt.tight_layout()
            plt.savefig(os.path.join(out, "cdf_%s_SAVE.png" % exp), dpi=150)
        plt.close()


def main():
    summary_csv = sys.argv[1]
    results_root = os.path.dirname(os.path.abspath(summary_csv))
    out = os.path.join(results_root, "figures")
    os.makedirs(out, exist_ok=True)
    plot_summary_bars(summary_csv, out)
    plot_timeseries(results_root, out)
    plot_latency_cdf(results_root, out)
    print("figures in", out)


if __name__ == "__main__":
    main()
