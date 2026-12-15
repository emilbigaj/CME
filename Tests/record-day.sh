#!/usr/bin/env bash
# Records one MDP3 channel's raw multicast until a given time, as hourly capture.py files, for offline replay through the live
# book code. Feed A takes the incremental, the book snapshot and the order-level snapshot (which seeds the order table), and
# rotates on the hour; feed B takes the incremental alone and rotates on the half hour, so a rotation gap on one feed is always
# covered by the other. Passive (kernel sockets, no kernel bypass); pinned to the build cores so it never contends with trading.
#
# Usage: record-day.sh <channelId> <A|B> <until "YYYY-MM-DD HH:MM" Chicago> <outDirectory>

set -euo pipefail

channel="$1" feed="$2" until="$3" outDirectory="$4"
config="$(ls -d /mnt/S/CME/Production/Config/20*/MDP3.json | sort | tail -1)"
server="/mnt/S/CME/Production/Config/CmeServer.json"

# Step 1: The feed's groups from the staged channel map, and the interface the feed arrives on.
read -r interface groups <<< "$(python3 - "$config" "$server" "$channel" "$feed" <<'EOF'
import json, sys
config, server, channel, feed = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
feeds = {f["FeedType"]: f for c in json.load(open(config))["Channels"] if c["ChannelId"] == channel for f in c["Feeds"] if f["Feed"] == feed}
interface = json.load(open(server))["MarketDataInterfaceIp" if feed == "A" else "MarketDataInterfaceIpB"]
kinds = ["I", "S", "SMBO"] if feed == "A" else ["I"]
print(interface, " ".join(f'{feeds[kind]["Ip"]} {feeds[kind]["Port"]}' for kind in kinds))
EOF
)"
endEpoch="$(TZ=America/Chicago date -d "$until" +%s)"
offset=$([[ "$feed" == "A" ]] && echo 0 || echo 1800)
mkdir -p "$outDirectory"

# Step 2: One file per hour until the end time, each run ending on the feed's rotation boundary.
while (( $(date +%s) < endEpoch )); do
	now=$(date +%s)
	next=$(( ( (now - offset) / 3600 + 1 ) * 3600 + offset ))
	(( next > endEpoch )) && next=$endEpoch
	file="$outDirectory/${channel}${feed}-$(TZ=America/Chicago date -d "@$now" +%Y%m%d-%H%M%S).bin"
	echo "$(date '+%F %T %Z') -> $file" >> "$outDirectory/${channel}${feed}.log"
	taskset -c 0-3 python3 "$(dirname "$0")/capture.py" "$interface" $(( next - now )) "$file" $groups >> "$outDirectory/${channel}${feed}.log" 2>&1 || { echo "$(date '+%F %T %Z') capture failed; retrying in 5 s" >> "$outDirectory/${channel}${feed}.log"; sleep 5; }
done
echo "$(date '+%F %T %Z') recording of $channel$feed finished" >> "$outDirectory/${channel}${feed}.log"
