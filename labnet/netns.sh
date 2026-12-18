#!/usr/bin/env bash
# Isolated lab (veth only, no route outside). Usage: sudo labnet/netns.sh up|down|offline GROUP|online GROUP|status
# Groups: lab (one IP = NAT), hostel, mobile, atk (isolated attacker host).  Server: 10.0.0.1, reached through "rtr".
set -e
UPLINK=${UPLINK:-200mbit}
netem() { ip netns exec "$1" tc qdisc replace dev "$2" root netem "${@:3}" \
          || echo "WARNING: netem unavailable, $1/$2 has NO delay/loss/rate limit" >&2; }
down() { for n in srv rtr lab hostel mobile atk; do ip netns del $n 2>/dev/null || true; done; }
up() {
  down
  for n in srv rtr lab hostel mobile atk; do ip netns add $n; ip -n $n link set lo up; done
  ip netns exec rtr sysctl -qw net.ipv4.ip_forward=1
  link() { # ns subnet ifname-in-router
    ip link add eth0 netns $1 type veth peer name $3 netns rtr
    ip -n $1 addr add $2.1/24 dev eth0; ip -n rtr addr add $2.254/24 dev $3
    ip -n $1 link set eth0 up; ip -n rtr link set $3 up
    ip -n $1 route add default via $2.254
  }
  link srv 10.0.0 to_srv
  link lab 10.0.1 to_lab
  link hostel 10.0.2 to_hostel
  link mobile 10.0.3 to_mobile
  link atk 10.0.4 to_atk
  # netem is applied on both directions of each access link (one-way values from the assignment)
  netem lab eth0 delay 2ms rate 100mbit limit 10000
  netem rtr to_lab delay 2ms rate 100mbit limit 10000
  netem hostel eth0 delay 15ms loss 0.1% rate 10mbit limit 10000
  netem rtr to_hostel delay 15ms loss 0.1% rate 10mbit limit 10000
  netem mobile eth0 delay 60ms 20ms loss 2% rate 2mbit limit 10000
  netem rtr to_mobile delay 60ms 20ms loss 2% rate 2mbit limit 10000
  netem srv eth0 rate $UPLINK limit 10000
  netem rtr to_srv rate $UPLINK limit 10000
}
status() {
  for n in srv rtr lab hostel mobile atk; do
    echo "=== $n ==="
    ip -n $n -br addr 2>/dev/null || echo "(not up)"
    ip netns exec $n tc qdisc show 2>/dev/null || true
  done
}
case "$1" in
  up) up ;; down) down ;; status) status ;;
  offline) ip -n $2 link set eth0 down ;;
  online) ip -n $2 link set eth0 up; ip -n $2 route replace default via $(ip -n $2 -4 -o addr show eth0 | awk 'NR==1 {print $4}' | sed 's/\.[0-9]*\/[0-9]*/.254/') ;;
  *) echo "usage: $0 up|down|status|offline G|online G"; exit 1 ;;
esac
