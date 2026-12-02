#!/usr/bin/env bash
# Start the Locust web UI for the tile load test.
#
#   ./run_ui.sh http://10.70.57.200:5009
#
# Then open http://localhost:8089 and click Start. The default shape
# (about 5.5 minutes) drives the users; the "Download Data" tab saves
# the CSV and HTML report afterwards. Every run gets its own folder,
# results/<YYYYMMDD_HHMMSS>/ (the newest sorts last), holding the tile logs
# (tiles.csv, tiles.csv.1, ...), Locust's stats CSVs and report.html. When you stop
# this script (Ctrl+C), summary_tiles.md is written there from the tile logs.
#
# Optional settings (environment variables), for example:
#   SEED=42 COLD_PCT=10 ./run_ui.sh http://10.70.57.200:5009
#   LOAD_SHAPE=daily ./run_ui.sh http://10.70.57.200:5009
#   PROCESSES=1 ./run_ui.sh http://10.70.57.200:5009   (default 6 worker processes)
#   WEB_PORT=9000 LOCUST_VENV=~/locust-env ./run_ui.sh http://10.70.57.200:5009
# See the header of locustfile.py for every setting.

set -eo pipefail

HOST="${1:-${HOST:-}}"
if [ -z "$HOST" ]; then
    echo "usage: $0 http://TILE_HOST:PORT" >&2
    echo "  e.g. $0 http://10.70.57.200:5009   (requests /api/v1/tiles/{z}/{x}/{y})" >&2
    exit 1
fi

cd "$(dirname "$0")"

VENV="${LOCUST_VENV:-$HOME/locust-env}"
if [ ! -f "$VENV/bin/activate" ]; then
    echo "virtualenv not found at $VENV (set LOCUST_VENV, or: python3 -m venv $VENV && $VENV/bin/pip install locust)" >&2
    exit 1
fi
# shellcheck disable=SC1091
source "$VENV/bin/activate"

# Each connection uses a file descriptor; the default limit (often 1024) is too low.
ulimit -n 65535 2>/dev/null || ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
echo "open-files limit: $(ulimit -n)"

# Same seed = same tiles on every run. Override with SEED=<number>.
export SEED="${SEED:-42}"

# One folder per run, named by start time, so runs never mix and the latest is
# the last one in `ls results`. Inside: one CSV line per tile request (zoom, x, y,
# status, wait ms) from every worker, plus the summary and Locust's own reports.
RUN_DIR="${RUN_DIR:-results/$(date +%Y%m%d_%H%M%S)}"
mkdir -p "$RUN_DIR"
export TILE_LOG="${TILE_LOG:-$RUN_DIR/tiles.csv}"
echo "Results folder: $RUN_DIR"

echo "Target:  $HOST   Method: ${REQUEST_METHOD:-GET}"
echo "Tile log: $TILE_LOG"
echo "Seed:    $SEED   Cold tiles: ${COLD_PCT:-0}%   Route: ${URL_TEMPLATE:-/api/v1/tiles/{z}/{x}/{y}}   Shape: ${LOAD_SHAPE:-steps}"
echo "Web UI:  http://localhost:${WEB_PORT:-8089}"

# One Locust process uses one CPU core. PROCESSES worker processes (default 6)
# spread the users over that many cores; 1 = the old single-process mode.
PROCESSES="${PROCESSES:-6}"
echo "Processes: $PROCESSES"
# Not "exec": when Locust exits (Ctrl+C in this terminal) the summary is written.
summarize() {
    trap - EXIT
    python3 summarize_tiles.py "$TILE_LOG" || true
}
trap summarize EXIT
locust -f locustfile.py --host "$HOST" --web-port "${WEB_PORT:-8089}" --processes "$PROCESSES" \
    --csv "$RUN_DIR/locust" --html "$RUN_DIR/report.html" || true
