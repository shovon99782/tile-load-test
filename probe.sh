#!/usr/bin/env bash
# Latency probe: run this in a second terminal (ideally on ANOTHER machine) while
# the load test runs. Once a second it fetches one tile on a NEW connection and logs
# where the time goes, so a slow request can be blamed on a phase:
#   dns / connect / tls  -> network or the client's own congestion
#   ttfb (wait for first byte) -> Cloudflare edge, or the origin if cf-cache-status is not HIT
#   download (total-ttfb) -> bandwidth between Cloudflare and this machine
#
#   ./probe.sh https://engine.mapnests.com/tile-engine [seconds] > probe.csv
HOST="${1:?usage: $0 https://HOST/tile-engine [seconds]}"
SECS="${2:-400}"
TILE="${TILE:-/api/v1/tiles/16/49226/28306}"   # a popular tile the load test also uses
echo "unix_time,code,cache,edge,dns,connect,tls,ttfb,total,download,bytes"
for _ in $(seq 1 "$SECS"); do
    curl -s -o /dev/null -m 60 -A "TileEngine-Probe/1.0" -D /tmp/probe_h.$$ \
        -w "$(date +%s),%{http_code},CACHE,EDGE,%{time_namelookup},%{time_connect},%{time_appconnect},%{time_starttransfer},%{time_total},DL,%{size_download}\n" \
        "$HOST$TILE" > /tmp/probe_l.$$ 2>/dev/null
    cache=$(grep -i '^cf-cache-status:' /tmp/probe_h.$$ | awk '{print tolower($2)}' | tr -d '\r')
    ray=$(grep -i '^cf-ray:' /tmp/probe_h.$$ | awk '{print $2}' | tr -d '\r'); edge="${ray##*-}"
    awk -F, -v c="${cache:-none}" -v e="${edge:-none}" 'BEGIN{OFS=","} {$3=c; $4=e; $10=sprintf("%.3f",$9-$8); print}' /tmp/probe_l.$$
    sleep 1
done
rm -f /tmp/probe_h.$$ /tmp/probe_l.$$
