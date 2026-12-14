# Scalable online-exam server (CN Assignment 3)

Needs Linux (or a Linux VM), Python 3.10+, iproute2; matplotlib for plots.

    ./run_all.sh quick          # tests, model, small loopback run
    sudo ./run_all.sh full      # all experiments in network namespaces, 5 seeds

Server:   python3 -m examserver.server_async --port 5000   (or server_threaded)
Load:     python3 -m loadgen --clients 2000 --arrival 60 --out results/run1
Audit:    python3 -m loadgen.audit exam.db results/run1.ledger.json
Protocol: see PROTOCOL.md

Check `netem` works (`sudo modprobe sch_netem`); otherwise paths have no delay or loss (a warning is printed).

## Still manual
* Packet traces: `sudo ip netns exec srv tcpdump -i eth0 -w results/x.pcap port 5000`
* Half-open detection: `sudo labnet/netns.sh offline mobile`, watch `ss -tno` and server counters.
* SYN flood (E7): not included. Run only inside the isolated namespaces, following your instructor's
  rules, with net.ipv4.tcp_syncookies 0 and 1; record `nstat` and legitimate-client latency.
