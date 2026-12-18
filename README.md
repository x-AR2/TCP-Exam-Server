# Scalable Online-Exam Server over TCP (CN Assignment 3)

Transport-layer design, load testing, durability verification, and hardening of a scalable online examination server built in Python over raw TCP.

## Group Members
- **Sannan Ahmad** (`SP25-BSE-118`) — Servers (`V1`/`V3`), core service, isolated `netns` testbed, experiment orchestration
- **Areej Raza Ali** (`SP25-BSE-028`) — Framing & application protocol, session/resume logic, SQLite WAL store, core tests
- **Asadullah Riaz** (`SP25-BSE-031`) — NAT-aware limits, observability metrics, load generator, audit tool, analytical model, plots

---

## Repository Structure
| Path | Purpose |
|---|---|
| `examserver/` | `server_threaded.py` (V1), `server_async.py` (V3), `core.py`, `protocol.py`, `session.py`, `store.py`, `limits.py`, `metrics.py`, `config.py`, `netutil.py` |
| `examserver/tests/` | 92 unit & integration tests (`test_protocol.py`, `test_store.py`, `test_limits.py`, `test_integration.py`, `test_metrics.py`, `test_loadgen.py`) |
| `loadgen/` | Async student load simulator (`client.py`, `__main__.py`) and SQLite correctness auditor (`audit.py`) |
| `labnet/` | Isolated veth Linux network-namespace topology & `tc netem` shaping (`netns.sh`) |
| `experiments/` | Automated `E1–E8` runner (`run.py`), Markdown tables (`tables.py`), transport evidence (`evidence.py`), plots (`plot.py`) |
| `analysis/` | Analytical queueing, `TIME_WAIT`, SYN-loss, and dead-peer capacity model (`capacity.py`) |
| `PROTOCOL.md` | Length-prefixed JSON framing, session/resume, durability, and idempotency rules |
| `run_all.sh` | End-to-end runner (`quick`, `fast`, `full` modes) |

---

## Key Verified Stats & Findings
Tested on Linux `7.3.7-arch1-1` (`x86_64`, 4 cores, 7.7 GiB RAM, Python `3.14.10`, `somaxconn=4096`, `cubic`):

- **Correctness & Test Suite:** **92 / 92** unit and integration tests passing (`unittest` & `pytest`), with **0** lost acknowledged answers, **0** duplicates, and **0** timer inconsistencies across all `E1–E8` experiment runs (`loadgen.audit`).
- **Concurrency Scaling (`E1`):** `ThreadedServer` (V1) degrades at 1,000 clients (`22.3%` error rate, `~20.6k` SYN retransmissions) and collapses at 2,000 clients (`122,023` `TcpExtListenOverflows`/`ListenDrops`), while `AsyncServer` (V3) handles burst & steady load with **0** overflows/drops.
- **Durability & Spike (`E3`, `capacity.py`):** SQLite WAL (`synchronous=FULL`) with `group` commit sustains a 400 req/s deadline spike (`SAVE p99 = 0.479 s`, `SUBMIT p99 = 0.158 s`) vs. `per_save`'s ~250 writes/s ceiling (`SAVE p99 = 0.619 s`).
- **`TIME_WAIT` & Port Exhaustion (`E4`):** `tcp_fin_timeout` `10 s` vs. `60 s` showed identical server `TIME_WAIT` peaks (`3,658` vs. `3,676`), confirming `TIME_WAIT` stays fixed at 60 s. Persistent connections reduced handshakes and `TIME_WAIT` ~10× (`435` vs. `4,215` connects); constraining ephemeral ports (`300` ports) triggered `24.9%` errors on a single IP vs. `9.17%` across 4 IPs.
- **Crash Recovery & Backoff (`E5`):** Mid-exam `SIGKILL` + WAL restart recovered in `3.01 s` with **0** lost saves; exponential backoff with jitter cut SYN retransmissions ~3× (`30` vs. `89` without backoff).
- **NAT & Security Hardening (`E7`):** Pre-login `IPLimiter` (`ip_max_conns=500`, released on `LOGIN`/`RESUME`) achieved `0.469 s` `LOGIN p95` and `0` rejections vs. naive strict per-IP throttling (`1,600` `BUSY` rejections, `30.801 s` `LOGIN p95`).
- **Heterogeneous Paths (`E6`, `E8`):** `netem` links (`lab` 2 ms/0%, `hostel` 15 ms/0.1%, `mobile` 60±20 ms/2% at 2 Mbps) yielded within-group `Jain >= 0.94–0.99` on lab/hostel; `dead-peer-mobile-offline` captured 221 keep-alive timer samples and `62` clean session resumes; `cubic` outperformed `reno` on mobile `SAVE p99` (`3.76 s` vs. `5.50 s`).

---

## Quick Start

Requirements: Linux (or Linux VM) with Python `3.10+` and `iproute2` (`ip`, `tc`, `ss`, `nstat`); `matplotlib` and `pytest` optional for plots/test runner.

```bash
# 1. Run all 92 unit & integration tests
python3 -m unittest discover -s examserver/tests -t .

# 2. Analytical capacity model
python3 analysis/capacity.py

# 3. Run server + load generator + DB audit manually
python3 -m examserver.server_async --port 5000 --fresh
python3 -m loadgen --clients 500 --arrival 30 --out results/run1
python3 -m loadgen.audit exam.db results/run1.ledger.json

# 4. Automated experiment suites (E1-E8)
./run_all.sh quick                 # Loopback smoke suite (no root)
sudo ./run_all.sh fast             # Isolated netns suite (400 clients, ~20-25 min)
sudo ./run_all.sh full             # Full netns suite (2,000 clients, 5 reps)
```

Check `netem` kernel support (`sudo modprobe sch_netem`); `labnet/netns.sh` prints a warning if `netem` is unavailable.

---

## Safety & Declarations
- **Isolated Lab Only:** `loadgen` refuses any non-private/non-loopback target IP, and `labnet/netns.sh` creates veth-only namespaces (`10.0.0.0/24`–`10.0.4.0/24`) with no external route. Security tests (`E7`) must only be run inside this isolated environment.
- **AI Assistance Declaration:** Core server and protocol design were reviewed and executed by the group; Google Antigravity AI assistance was used for expanding the test suite (`test_metrics.py`, `test_loadgen.py`, edge-case integration tests), experiment/evidence automation (`experiments/`, `labnet/netns.sh`, `run_all.sh`), and report formatting.
