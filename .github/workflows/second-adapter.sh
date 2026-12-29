#!/usr/bin/env bash
# Added by JaminB, 2026: whether a session held to one adapter sends by another one. For a runner of GitHub's only.
# 192.0.2.0/24 is for documentation, and goes by the runner's own adapter unless something holds it off.
set -euo pipefail

test=(cargo test --locked -p librqbit --no-default-features --features rust-tls)
"${test[@]}" --no-run
heard=$(mktemp)
sudo ip link add mote0 type dummy
sudo ip addr add 10.77.0.2/24 dev mote0
sudo ip link set mote0 up
sudo tcpdump -lni any net 192.0.2.0/24 >"$heard" &
sleep 3
# That it would be heard at the runner's own adapter: a datagram that nothing holds.
echo x >/dev/udp/192.0.2.9/9
"${test[@]}" a_session_is_held_to_a_second_adapter -- --ignored --nocapture
sleep 1
sudo pkill tcpdump
wait || true

echo "heard, by adapter, source and destination:"
awk '{ split($5, from, "."); split($7, to, "."); print $2, from[1]"."from[2]"."from[3]"."from[4], to[1]"."to[2]"."to[3]"."to[4] }' "$heard" | sort | uniq -c
# (One line was empty in the first run.)
sed -i '/^$/d' "$heard"
grep -v ' mote0 ' "$heard" | grep -q '> 192\.0\.2\.9\.9:' || { echo "the capture does not work"; exit 1; }
if grep -v ' mote0 ' "$heard" | grep -v '> 192\.0\.2\.9\.9:'; then
  echo "sent by another adapter"
  exit 1
fi
# The trackers, the DHT's first node and the peer, before and after the adapter was made anew.
for from in 2 3; do
  for to in 1 2 3 4; do
    grep -q " mote0 .* 10\.77\.0\.$from\.[0-9]* > 192\.0\.2\.$to\." "$heard" || { echo "nothing from .$from to .$to"; exit 1; }
  done
done
