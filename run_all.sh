#!/usr/bin/env bash
# ./run_all.sh quick [E1..]       (no root, loopback)
# sudo ./run_all.sh fast [E1..]   (emulated lab, 400 clients, 30s, 1 rep -> ~1-4 min per test)
# sudo ./run_all.sh full [E1..]   (emulated lab, 2000 clients, 180s, 5 reps)
set -e
cd "$(dirname "$0")"

cleanup() {
  if [ -n "${SUDO_USER:-}" ]; then
    chown -R "$SUDO_USER":"$(id -gn "$SUDO_USER")" results capacity.txt system_info.txt 2>/dev/null || true
  fi
}
trap cleanup EXIT

ulimit -n 65535 2>/dev/null || ulimit -n "$(ulimit -Hn)"
if [ "${SKIP_TESTS:-0}" != "1" ]; then
  python3 -m unittest discover -s examserver/tests -t .
fi
python3 analysis/capacity.py | tee capacity.txt
(uname -a; python3 --version; nproc; free -h; sysctl net.core.somaxconn net.ipv4.tcp_max_syn_backlog \
  net.ipv4.tcp_syncookies net.ipv4.tcp_congestion_control net.ipv4.ip_local_port_range) > system_info.txt 2>&1 || true

INHIBIT=""
if command -v systemd-inhibit >/dev/null 2>&1; then
  INHIBIT="systemd-inhibit --what=sleep:idle --who=cn_server --why=Running_experiments"
fi

case "$1" in
  full)
    shift
    $INHIBIT python3 experiments/run.py --netns --pcap --skip-done "$@"
    ;;
  fast)
    shift
    $INHIBIT python3 experiments/run.py --netns --fast --pcap --skip-done "$@"
    ;;
  quick|"")
    [ "$1" = quick ] && shift
    python3 experiments/run.py --quick "$@"
    ;;
  *)
    # Allow passing experiment names directly, e.g. ./run_all.sh E1 E2
    python3 experiments/run.py --quick "$@"
    ;;
esac

python3 experiments/tables.py results
python3 experiments/evidence.py results
SUMMARY_CSV="results/summary_all.csv"
[ -f "$SUMMARY_CSV" ] || SUMMARY_CSV=$(ls -t results/summary_*.csv 2>/dev/null | head -n 1 || true)
if [ -n "$SUMMARY_CSV" ]; then
  if [ -n "${SUDO_USER:-}" ]; then
    cleanup
    sudo -u "$SUDO_USER" python3 experiments/plot.py "$SUMMARY_CSV" || echo "plots skipped (pip install matplotlib)"
  else
    python3 experiments/plot.py "$SUMMARY_CSV" || echo "plots skipped (pip install matplotlib)"
  fi
fi
