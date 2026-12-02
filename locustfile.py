"""
Locust load test for the tile engine, modelling a phone map client.

What one simulated user does (a "map session"):
  1. Opens the map: fetches the tiles of one viewport in a burst, with a
     limited number of parallel connections, like a phone does.
  2. Pans a few times: each pan fetches only the newly exposed tiles.
  3. Sometimes zooms in one level (this is where uncached zoom 19+ tiles show up).
  4. Idles until the end of its cycle, then starts a new session.

The load is expressed in MAP LOADS PER SECOND, the same unit as the Google
console "Traffic by Response Code" export (peak ~15/s). Tile requests per
second = map loads/s x tiles per map load (~30 with the defaults; the real
figure is printed when the test stops).

Usage (use the locust-env virtualenv):

    # Web UI on http://localhost:8089 (shape below drives the users)
    locust -f locustfile.py --host http://10.70.57.200:5009

    # Headless, with reports
    mkdir -p results
    locust -f locustfile.py --host http://10.70.57.200:5009 --headless \
        --csv results/run1 --html results/run1.html

    # Fixed user count instead of a shape (LOAD_SHAPE=none)
    LOAD_SHAPE=none locust -f locustfile.py --host http://10.70.57.200:5009 \
        --headless -u 300 -r 20 -t 10m

Run it from a machine that is NOT the tile server, or the generator steals
CPU from renderd and Apache and distorts the result.

Configuration (environment variables, all optional):

  Target
    Every request is GET /api/v1/tiles/{z}/{x}/{y}, e.g.
    http://10.70.57.200:5009/api/v1/tiles/17/98454/56611 (no .png, no other route).

  Load shape
    LOAD_SHAPE            steps (default) | stairs | daily | none
    CYCLE_SECONDS         seconds between a user's map loads (default 20).
                          users = map loads/s x CYCLE_SECONDS
    RATE_MULTIPLIER       scale every rate, e.g. 2 for a 2x safety margin (default 1)
    steps:  BASE_LOADS_PER_SEC (15)  BURST_LOADS_PER_SEC (20)
            RAMP_SECONDS (30)  HOLD_SECONDS (120)  BURST_HOLD_SECONDS (60)
            -> about 5.5 minutes in total
    stairs: find the breaking point: climb in equal steps, hold each, no burst
            START_LOADS_PER_SEC (15)  STEP_LOADS_PER_SEC (5)  STAIR_STEPS (8)
            STEP_RAMP_SECONDS (10)  STEP_HOLD_SECONDS (60)
            -> 15, 20, ... 50 loads/s = 300, 400, ... 1000 users, about 9.5 minutes.
            Compare p95 and errors per 30 s window in the summary: the limit is
            the last step where p95 stays flat and errors stay at 0.
    daily:  CSV_PATH (Traffic_by_Response_Code.csv next to this file)
            DAILY_SAMPLE_SECONDS (1): replay time of each 5-minute CSV point
            -> 578 points, about 10 minutes in total

  Client behaviour
    TILE_CONCURRENCY      parallel tile requests per user (default 8)
    VIEW_COLS / VIEW_ROWS viewport size in tiles (default 3 x 5)
    PANS_MIN / PANS_MAX   pans per session (default 0 / 6)
    PAN_DELAY_MIN / _MAX  seconds between pans (default 0.5 / 2.0)
    ZOOM_IN_PROB          chance of one zoom-in per session (default 0.3)
    ZOOM_WEIGHTS          "14:10,15:20,16:30,17:25,18:15" start zoom mix

  Where the tiles are
    CITY_MIX              traffic share per city, e.g. "dhaka:70,chittagong:20,sylhet:10".
                          Default: Dhaka 70, Chittagong 12, plus Gazipur,
                          Narayanganj, Sylhet, Khulna, Rajshahi, Cumilla,
                          Mymensingh, Rangpur, Barishal. The default split is an
                          assumption: replace it with Foodi's real order split.
                          All locations are inside Bangladesh (checked at start-up).

  Cache temperature
    COLD_PCT              percent of tile requests replaced by a random
                          zoom 19-21 tile in one of the cities, which is almost
                          certainly not cached (default 0). Use e.g. 10 for the
                          "warm cache + 10% cold" test.

  Repeatability
    SEED                  integer. The same SEED replays the same tiles, cities,
                          pans and cold tiles, so two runs can be compared on
                          identical input. Unset = different every run.
                          Timing and request interleaving still vary a little.
    WORKER_INDEX          normally not needed: with --processes the index is taken
                          from Locust. Only set it to override that.

  Diagnostics
    TILE_LOG              path of a CSV that gets one line per tile request:
                          unix_time,zoom,x,y,cold,status,wait_ms,bytes.
                          Find the slowest tiles with:
                          sort -t, -k7 -n -r FILE | head
    ERROR_MAX_CHARS       longest error message shown in the UI (default 200).
                          Messages are the server's actual response, with URLs and
                          tile paths replaced so identical errors group together.

  Request type
    REQUEST_METHOD        GET (default) or HEAD. HEAD asks for the status and headers
                          only (cache status, content-length, edge) and downloads no
                          image, so the load generator's own connection stops being the
                          limit. It tests the CDN and origin, not the image download:
                          a CDN miss still fetches the full tile from the origin.
                          The "bytes" column then holds the content-length header.

  Timeouts
    NETWORK_TIMEOUT    client read timeout in seconds (default 70, above the
                          server's 55s proxy timeout so server-side behaviour
                          is what you measure)
"""

import csv
import logging
import math
import os
import random
import re
import time
import traceback
from bisect import bisect
from collections import Counter
from http import HTTPStatus
from itertools import accumulate, count

import gevent
from gevent.pool import Pool
from locust import FastHttpUser, LoadTestShape, constant, events, task
from locust.runners import MasterRunner


# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
def _env(name, default, cast=str):
    value = os.environ.get(name)
    return default if value in (None, "") else cast(value)


# Request format: GET <host>/api/v1/tiles/{z}/{x}/{y} (the Go tile service).
# Override URL_TEMPLATE to hit Apache/mod_tile directly, e.g.
#   URL_TEMPLATE=/tile/{z}/{x}/{y}.png ./run_ui.sh http://localhost:80
URL_TEMPLATE = _env("URL_TEMPLATE", "/api/v1/tiles/{z}/{x}/{y}")

LOAD_SHAPE = _env("LOAD_SHAPE", "steps")
if LOAD_SHAPE not in ("steps", "stairs", "daily", "none"):
    raise ValueError("LOAD_SHAPE must be steps, stairs, daily or none")

CYCLE_SECONDS = _env("CYCLE_SECONDS", 20.0, float)
RATE_MULTIPLIER = _env("RATE_MULTIPLIER", 1.0, float)

TILE_CONCURRENCY = _env("TILE_CONCURRENCY", 8, int)
VIEW_COLS = _env("VIEW_COLS", 3, int)
VIEW_ROWS = _env("VIEW_ROWS", 5, int)
PANS_MIN = _env("PANS_MIN", 0, int)
PANS_MAX = _env("PANS_MAX", 6, int)
PAN_DELAY_MIN = _env("PAN_DELAY_MIN", 0.5, float)
PAN_DELAY_MAX = _env("PAN_DELAY_MAX", 2.0, float)
ZOOM_IN_PROB = _env("ZOOM_IN_PROB", 0.3, float)
MAX_ZOOM = 21

COLD_PCT = _env("COLD_PCT", 0.0, float)
COLD_MIN_ZOOM, COLD_MAX_ZOOM = 19, 21
NETWORK_TIMEOUT = _env("NETWORK_TIMEOUT", 70.0, float)
# Longest error message shown in the UI (the server's response body, trimmed).
ERROR_MAX_CHARS = _env("ERROR_MAX_CHARS", 200, int)
# Optional CSV with one line per tile request (zoom, x, y, status, wait ms).
TILE_LOG = _env("TILE_LOG", "")
REQUEST_METHOD = _env("REQUEST_METHOD", "GET").upper()
if REQUEST_METHOD not in ("GET", "HEAD"):
    raise ValueError("REQUEST_METHOD must be GET or HEAD")

# Repeatability: with SEED set, every simulated user draws from its own random
# generator seeded from (SEED, WORKER_INDEX, user number), so the same seed
# replays the same tile sequence. Without SEED each run is different.
SEED = _env("SEED", None, int)
_WORKER_INDEX_ENV = _env("WORKER_INDEX", None, int)
_runner = None


@events.init.add_listener
def _remember_runner(environment, **_kwargs):
    global _runner
    _runner = environment.runner


def _worker_index():
    """0 for a single process; the worker's own index (0, 1, 2...) with
    --processes or --worker, so each worker sends different tiles and writes
    its own TILE_LOG file. WORKER_INDEX in the environment overrides it."""
    if _WORKER_INDEX_ENV is not None:
        return _WORKER_INDEX_ENV
    return max(getattr(_runner, "worker_index", 0), 0)
_USER_NUMBER = count()


def _parse_zoom_weights(text):
    pairs = [item.split(":") for item in text.split(",")]
    zooms = [int(z) for z, _ in pairs]
    weights = [float(w) for _, w in pairs]
    return zooms, weights


START_ZOOMS, START_ZOOM_WEIGHTS = _parse_zoom_weights(
    _env("ZOOM_WEIGHTS", "14:10,15:20,16:30,17:25,18:15")
)

# Cities, all inside Bangladesh. Each entry is:
#   name: (default traffic share, cold-tile radius in degrees, area centres)
# Area centres are approximate (lat, lon), ordered by popularity; a Zipf
# distribution within a city makes the first centres far more likely, like real
# traffic, which is what makes a tile cache effective.
# The traffic shares are an ASSUMPTION, not client data: override them with
# CITY_MIX="dhaka:70,chittagong:20,sylhet:10" once you know the real split.
CITIES = {
    "dhaka": (70, 0.10, [
        ("Gulshan", 23.7925, 90.4078),
        ("Banani", 23.7940, 90.4043),
        ("Dhanmondi", 23.7461, 90.3742),
        ("Mirpur 10", 23.8069, 90.3687),
        ("Uttara", 23.8759, 90.3795),
        ("Mohakhali", 23.7776, 90.4062),
        ("Farmgate", 23.7561, 90.3872),
        ("Mohammadpur", 23.7662, 90.3589),
        ("Badda", 23.7806, 90.4258),
        ("Bashundhara", 23.8143, 90.4260),
        ("Motijheel", 23.7330, 90.4172),
        ("Banasree", 23.7627, 90.4332),
    ]),
    "chittagong": (12, 0.06, [
        ("GEC Circle", 22.3590, 91.8216),
        ("Agrabad", 22.3243, 91.8105),
        ("Khulshi", 22.3607, 91.8003),
    ]),
    "gazipur": (4, 0.05, [("Gazipur Chowrasta", 23.9999, 90.4203)]),
    "narayanganj": (3, 0.05, [("Narayanganj", 23.6238, 90.5000)]),
    "sylhet": (3, 0.05, [
        ("Zindabazar", 24.8995, 91.8687),
        ("Amberkhana", 24.9021, 91.8725),
    ]),
    "khulna": (2, 0.05, [("Khulna", 22.8456, 89.5403)]),
    "rajshahi": (2, 0.05, [("Rajshahi", 24.3745, 88.6042)]),
    "cumilla": (1.5, 0.04, [("Cumilla", 23.4607, 91.1809)]),
    "mymensingh": (1, 0.04, [("Mymensingh", 24.7471, 90.4203)]),
    "rangpur": (0.5, 0.04, [("Rangpur", 25.7439, 89.2752)]),
    "barishal": (0.5, 0.04, [("Barishal", 22.7010, 90.3535)]),
}
JITTER_DEG = 0.01  # ~1.1 km spread around an area centre

# Coarse Bangladesh bounding box, used only to catch typos in the table above.
BD_LAT = (20.55, 26.65)
BD_LON = (88.00, 92.70)


def _parse_city_mix(text):
    mix = {}
    for item in text.split(","):
        name, weight = item.split(":")
        name = name.strip().lower()
        if name not in CITIES:
            raise ValueError(f"unknown city {name!r} in CITY_MIX; known: {sorted(CITIES)}")
        mix[name] = float(weight)
    return mix


CITY_MIX = (
    _parse_city_mix(os.environ["CITY_MIX"])
    if os.environ.get("CITY_MIX")
    else {name: spec[0] for name, spec in CITIES.items()}
)
CITY_NAMES = list(CITY_MIX)
CITY_WEIGHTS = [CITY_MIX[name] for name in CITY_NAMES]
CENTER_CUM_WEIGHTS = {
    name: list(accumulate(1.0 / rank for rank in range(1, len(spec[2]) + 1)))
    for name, spec in CITIES.items()
}

for _name, (_share, _radius, _centers) in CITIES.items():
    for _label, _lat, _lon in _centers:
        if not (BD_LAT[0] <= _lat - _radius and _lat + _radius <= BD_LAT[1]
                and BD_LON[0] <= _lon - _radius and _lon + _radius <= BD_LON[1]):
            raise ValueError(f"{_name}/{_label} ({_lat}, {_lon}) is outside Bangladesh")

HEADERS = {"Accept": "image/png",
           "User-Agent": os.environ.get("LOAD_TEST_UA", "TileEngine-LocustLoadTest/1.0")}


# --------------------------------------------------------------------------
# Tile maths
# --------------------------------------------------------------------------
def lonlat_to_tile(lon, lat, z):
    n = 2**z
    x = int((lon + 180.0) / 360.0 * n)
    y = int((1.0 - math.asinh(math.tan(math.radians(lat))) / math.pi) / 2.0 * n)
    return max(0, min(n - 1, x)), max(0, min(n - 1, y))


def view_tiles(z, cx, cy):
    """Tiles of a VIEW_COLS x VIEW_ROWS viewport centred on tile (cx, cy)."""
    n = 2**z
    x0 = cx - VIEW_COLS // 2
    y0 = cy - VIEW_ROWS // 2
    return {
        (z, x, y)
        for x in range(x0, x0 + VIEW_COLS)
        for y in range(y0, y0 + VIEW_ROWS)
        if 0 <= x < n and 0 <= y < n
    }


def _pick_city(rng):
    return rng.choices(CITY_NAMES, weights=CITY_WEIGHTS)[0]


def pick_center(rng):
    """A (lat, lon) inside Bangladesh: weighted city, then Zipf-weighted area."""
    city = _pick_city(rng)
    centers = CITIES[city][2]
    cum = CENTER_CUM_WEIGHTS[city]
    index = min(bisect(cum, rng.uniform(0, cum[-1])), len(centers) - 1)
    _, lat, lon = centers[index]
    return (
        lat + rng.gauss(0, JITTER_DEG),
        lon + rng.gauss(0, JITTER_DEG),
    )


def cold_tile(rng):
    """A random zoom 19-21 tile inside one of the cities (almost surely uncached)."""
    city = _pick_city(rng)
    _, radius, centers = CITIES[city]
    _, lat, lon = rng.choice(centers)
    z = rng.randint(COLD_MIN_ZOOM, COLD_MAX_ZOOM)
    x, y = lonlat_to_tile(
        lon + rng.uniform(-radius, radius),
        lat + rng.uniform(-radius, radius),
        z,
    )
    return z, x, y


# --------------------------------------------------------------------------
# Per-process counters, printed when the test stops
# --------------------------------------------------------------------------
COUNTERS = {"map_loads": 0, "tiles": 0, "cold_tiles": 0, "failed_loads": 0,
            "ok": 0, "failed": 0}
CF_STATUS = Counter()  # Cloudflare cf-cache-status (lowercase) -> tile requests
CF_COLO = Counter()  # Cloudflare edge (cf-ray suffix, e.g. DAC) -> tile requests
FAIL_REASONS = Counter()  # cleaned error message -> number of tile requests
MAP_LOAD_MS = []  # time until every tile of a viewport arrived
MAP_LOAD_MS_CAP = 200_000
OK_WAIT_MS = []  # wait of each successful tile request
OK_WAIT_MS_CAP = 500_000
FAIL_PER_LOAD = []  # failed tiles in each map load (a whole session)
FAIL_PER_LOAD_CAP = 200_000
FAIL_BUCKETS = ["0", "1", "2", "3-5", "6-10", "11-20", "21+"]


def _failed_bucket(n):
    """Group a failed-tile count so the UI shows a handful of rows, not one per number."""
    if n <= 2:
        return str(n)
    for limit, label in ((5, "3-5"), (10, "6-10"), (20, "11-20")):
        if n <= limit:
            return label
    return "21+"


@events.test_stop.add_listener
def _print_summary(environment, **_kwargs):
    loads = COUNTERS["map_loads"]
    if not loads:
        return
    ordered = sorted(MAP_LOAD_MS)

    def pct(values, p):
        return values[min(len(values) - 1, int(len(values) * p))] if values else 0

    done = COUNTERS["ok"] + COUNTERS["failed"]

    def share(n):
        return f"{100.0 * n / done:.1f}%" if done else "n/a"

    print("\n=== Tile load summary (this process) ===")
    print(f"Tile requests sent:     {COUNTERS['tiles']}")
    print(f"  succeeded (200/304):  {COUNTERS['ok']}  ({share(COUNTERS['ok'])})")
    print(f"  failed:               {COUNTERS['failed']}  ({share(COUNTERS['failed'])})")
    if COUNTERS["tiles"] != done:
        print(f"  (not finished when the test stopped: {COUNTERS['tiles'] - done})")
    if FAIL_REASONS:
        print("  top failure reasons:")
        for reason, n in FAIL_REASONS.most_common(5):
            print(f"    {n:>8}  {reason}")
    ok_sorted = sorted(OK_WAIT_MS)
    if ok_sorted:
        print("  successful tile wait (ms): "
              f"p50={pct(ok_sorted, 0.50):.0f} p95={pct(ok_sorted, 0.95):.0f} "
              f"p99={pct(ok_sorted, 0.99):.0f}")
    print(f"Cold tile requests:     {COUNTERS['cold_tiles']}")
    if CF_STATUS:
        total = sum(CF_STATUS.values())
        print("CDN (cf-cache-status):  " + ", ".join(
            f"{k} {n} ({100.0 * n / total:.1f}%)" for k, n in CF_STATUS.most_common()))
        cached = sum(CF_STATUS[k] for k in ("hit", "stale", "updating", "revalidated"))
        print(f"  cached from CDN:      {cached} of {total}  ({100.0 * cached / total:.1f}%)"
              f"   to origin: {total - cached}")
    if CF_COLO:
        total = sum(CF_COLO.values())
        print("Cloudflare edge (cf-ray): " + ", ".join(
            f"{k} {n} ({100.0 * n / total:.1f}%)" for k, n in CF_COLO.most_common()))
    finished = len(FAIL_PER_LOAD) or loads
    print(f"Map loads:              {loads} started, {finished} finished"
          "  (percentages below use the finished ones)")
    print(f"Tiles per map load:     {COUNTERS['tiles'] / loads:.1f}  "
          "(use this to refine the tiles-per-load assumption)")
    print(f"Map loads with at least one failed tile: {COUNTERS['failed_loads']} "
          f"({100.0 * COUNTERS['failed_loads'] / finished:.1f}%)")
    if FAIL_PER_LOAD:
        per_load = sorted(FAIL_PER_LOAD)
        by_bucket = Counter(_failed_bucket(n) for n in per_load)
        print("Failed tiles per map load (a map load = opening viewport + pans + zoom-in):")
        for label in FAIL_BUCKETS:
            n = by_bucket.get(label, 0)
            print(f"    {label:>6} failed: {n:>8} map loads  ({100.0 * n / len(per_load):.1f}%)")
        print(f"    average {sum(per_load) / len(per_load):.1f}, "
              f"median {pct(per_load, 0.50)}, p95 {pct(per_load, 0.95)}, max {per_load[-1]}")
    print("Initial viewport complete, failed tiles included (ms): "
          f"p50={pct(ordered, 0.50):.0f} p95={pct(ordered, 0.95):.0f} "
          f"p99={pct(ordered, 0.99):.0f}")


# --------------------------------------------------------------------------
# Diagnostics: failure reasons and an optional per-request wait log
# --------------------------------------------------------------------------
def _clean_error_text(text, path):
    """Make an error message groupable: the Failures tab shows one row per
    distinct message, so strip anything that differs between tiles (URLs,
    the request path, HTML markup) before using it."""
    text = re.sub(r"<[^>]+>", " ", text)  # drop HTML tags first
    if path:
        text = text.replace(path, "<path>")
    text = re.sub(r"https?://\S+", "<url>", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:ERROR_MAX_CHARS]


def failure_message(code, content, error, path):
    """The server's (or the client library's) actual error, cleaned for grouping.

    HTTP errors:  "HTTP 404 Not Found: <the response body text>"
    No response:  "<ExceptionName>: <the exception text>", e.g. a timeout or
                  "ConnectionRefusedError: [Errno 111] Connection refused".
    """
    if not code:  # 0 / None: the request never produced an HTTP response
        if error is None:
            return "no response"
        return _clean_error_text(f"{type(error).__name__}: {error}", path)
    try:
        message = f"HTTP {code} {HTTPStatus(code).phrase}"
    except ValueError:
        message = f"HTTP {code}"
    body = _clean_error_text((content or b"").decode("utf-8", "replace"), path)
    return f"{message}: {body}" if body else message


_tile_log = None
_tile_log_closed = False
_SEEN_CLIENT_ERRORS = set()


def _log_tile(z, x, y, cold, code, wait_ms, size, cdn="none", colo="none"):
    """One CSV line per tile request, when TILE_LOG is set."""
    global _tile_log
    if not TILE_LOG or _tile_log_closed:
        return
    if _tile_log is None:
        path = TILE_LOG if _worker_index() == 0 else f"{TILE_LOG}.{_worker_index()}"
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        is_new = not os.path.exists(path) or os.path.getsize(path) == 0
        # Append, never truncate: a second run in the same UI session, or a
        # request that finishes after the test stopped, must not wipe the log.
        _tile_log = open(path, "a", buffering=1 << 16)
        if is_new:
            _tile_log.write("unix_time,zoom,x,y,cold,status,wait_ms,bytes,cdn,colo\n")
    _tile_log.write(
        f"{time.time():.3f},{z},{x},{y},{int(cold)},{code},{wait_ms:.0f},{size},{cdn},{colo}\n"
    )


@events.test_start.add_listener
def _reset_for_new_run(environment, **_kwargs):
    """Start every run (the UI can run several) from zero."""
    global _tile_log_closed
    _tile_log_closed = False
    for key in COUNTERS:
        COUNTERS[key] = 0
    FAIL_REASONS.clear()
    CF_STATUS.clear()
    CF_COLO.clear()
    MAP_LOAD_MS.clear()
    OK_WAIT_MS.clear()
    FAIL_PER_LOAD.clear()


@events.test_stop.add_listener
def _close_tile_log(environment, **_kwargs):
    global _tile_log, _tile_log_closed
    _tile_log_closed = True  # requests still in flight must not reopen the file
    if _tile_log is not None:
        _tile_log.close()
        _tile_log = None


# --------------------------------------------------------------------------
# The simulated phone
# --------------------------------------------------------------------------
class MapUser(FastHttpUser):
    wait_time = constant(0)  # pacing is done inside the task (CYCLE_SECONDS)
    concurrency = TILE_CONCURRENCY
    connection_timeout = 10.0
    network_timeout = NETWORK_TIMEOUT

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # A trailing slash or space in the host (easy to paste into the UI's
        # Host box) makes the HTTP client raise ValueError on every request.
        self.client.base_url = (self.client.base_url or "").strip().rstrip("/")
        number = next(_USER_NUMBER)
        self.rng = random.Random(
            None if SEED is None else (SEED * 1_000_003 + _worker_index()) * 1_000_003 + number
        )

    def on_start(self):
        # Spread users out so they do not all open the map at once.
        gevent.sleep(self.rng.uniform(0, CYCLE_SECONDS))

    def _fetch_tile(self, z, x, y, cold=False):
        url = URL_TEMPLATE.format(z=z, x=x, y=y)
        # Group by zoom (cold tiles on their own row) so the UI table stays
        # readable instead of having one row per tile.
        name = f"tile z{z} cold" if cold else f"tile z{z}"
        started = time.perf_counter()
        try:
            with self.client.request(
                REQUEST_METHOD, url, name=name, headers=HEADERS, catch_response=True
            ) as resp:
                wait_ms = (time.perf_counter() - started) * 1000.0
                code = resp.status_code
                # Cloudflare: hit, miss, expired, revalidated, stale, updating,
                # bypass, dynamic (= not cacheable, always goes to origin).
                cdn = ((resp.headers or {}).get("cf-cache-status") or "none").strip().lower()
                CF_STATUS[cdn] += 1
                # cf-ray looks like "a631efcf388cded3-DAC": the part after the
                # dash is the Cloudflare data centre (edge) that served us.
                ray = ((resp.headers or {}).get("cf-ray") or "").strip()
                colo = ray.rsplit("-", 1)[-1].upper() if "-" in ray else "none"
                CF_COLO[colo] += 1
                if REQUEST_METHOD == "HEAD":
                    # No body is sent for HEAD; the real size is in content-length.
                    try:
                        size = int((resp.headers or {}).get("content-length") or 0)
                    except ValueError:
                        size = 0
                else:
                    size = len(resp.content or b"")
                _log_tile(z, x, y, cold, code, wait_ms, size, cdn, colo)
                if code in (200, 304):
                    resp.success()
                    COUNTERS["ok"] += 1
                    if len(OK_WAIT_MS) < OK_WAIT_MS_CAP:
                        OK_WAIT_MS.append(wait_ms)
                else:
                    message = failure_message(
                        code, resp.content, getattr(resp, "error", None), url
                    )
                    resp.failure(message)
                    COUNTERS["failed"] += 1
                    FAIL_REASONS[message] += 1
                    self._burst_failures += 1
        except Exception as exc:
            # The HTTP client itself crashed (for example on an error response
            # with a binary body). Record it instead of silently losing the request.
            wait_ms = (time.perf_counter() - started) * 1000.0
            kind = type(exc).__name__
            if kind not in _SEEN_CLIENT_ERRORS:  # show the real error once per type
                _SEEN_CLIENT_ERRORS.add(kind)
                logging.getLogger("locust").error(
                    "Client library error %s on %s (host=%r). First occurrence:\n%s",
                    kind, url, self.client.base_url, traceback.format_exc(),
                )
            _log_tile(z, x, y, cold, -1, wait_ms, 0)
            message = failure_message(0, None, exc, url)
            COUNTERS["failed"] += 1
            FAIL_REASONS[message] += 1
            self.environment.events.request.fire(
                request_type="GET",
                name=name,
                response_time=wait_ms,
                response_length=0,
                response=None,
                context={},
                exception=RuntimeError(message),
            )
            self._burst_failures += 1

    def _fetch_burst(self, tiles):
        """Fetch tiles with limited parallelism. Returns (elapsed ms, failures, tiles)."""
        batch = []
        for tile in tiles:
            cold = bool(COLD_PCT) and self.rng.uniform(0, 100) < COLD_PCT
            if cold:
                tile = cold_tile(self.rng)
                COUNTERS["cold_tiles"] += 1
            batch.append((*tile, cold))

        self._burst_failures = 0
        COUNTERS["tiles"] += len(batch)  # count as sent before waiting for answers
        started = time.perf_counter()
        pool = Pool(TILE_CONCURRENCY)
        for z, x, y, cold in batch:
            pool.spawn(self._fetch_tile, z, x, y, cold)
        pool.join()
        return (time.perf_counter() - started) * 1000.0, self._burst_failures, len(batch)

    def _record_map_load(self, tiles, failed, wait_ms):
        """One finished map load: how many of its tiles failed."""
        if failed:
            COUNTERS["failed_loads"] += 1
        if len(FAIL_PER_LOAD) < FAIL_PER_LOAD_CAP:
            FAIL_PER_LOAD.append(failed)
        # Also show it in the UI as its own row (Statistics and Failures tabs).
        # # Requests = map loads, # Fails = map loads with at least one failed
        # tile, and the Failures message says how many tiles failed in that load.
        # Response time = time spent waiting for tiles in the whole map load
        # (the pauses between pans are not included).
        self.environment.events.request.fire(
            request_type="MAP",
            name="map load (all its tiles)",
            response_time=wait_ms,
            response_length=0,
            response=None,
            context={},
            exception=(
                RuntimeError(f"{_failed_bucket(failed)} tiles failed in this map load")
                if failed else None
            ),
        )

    @task
    def map_session(self):
        started = time.monotonic()
        load_tiles = load_failed = 0  # tiles requested / failed in this whole map load
        load_wait_ms = 0.0            # time spent waiting for tiles

        lat, lon = pick_center(self.rng)
        z = self.rng.choices(START_ZOOMS, weights=START_ZOOM_WEIGHTS)[0]
        cx, cy = lonlat_to_tile(lon, lat, z)

        # 1. Open the map.
        shown = view_tiles(z, cx, cy)
        elapsed_ms, failures, n = self._fetch_burst(shown)
        load_tiles += n
        load_failed += failures
        load_wait_ms += elapsed_ms
        COUNTERS["map_loads"] += 1
        if len(MAP_LOAD_MS) < MAP_LOAD_MS_CAP:
            MAP_LOAD_MS.append(elapsed_ms)

        # 2. Pan around (only newly exposed tiles are fetched).
        for _ in range(self.rng.randint(PANS_MIN, PANS_MAX)):
            gevent.sleep(self.rng.uniform(PAN_DELAY_MIN, PAN_DELAY_MAX))
            dx, dy = self.rng.choice([(1, 0), (-1, 0), (0, 1), (0, -1)])
            dist = self.rng.choice([1, 1, 2])
            cx, cy = cx + dx * dist, cy + dy * dist
            new_view = view_tiles(z, cx, cy)
            ms, failures, n = self._fetch_burst(new_view - shown)
            load_tiles += n
            load_failed += failures
            load_wait_ms += ms
            shown = new_view

        # 3. Sometimes zoom in one level (often beyond the pre-rendered zooms).
        if z < MAX_ZOOM and self.rng.random() < ZOOM_IN_PROB:
            gevent.sleep(self.rng.uniform(PAN_DELAY_MIN, PAN_DELAY_MAX))
            z, cx, cy = z + 1, cx * 2, cy * 2
            ms, failures, n = self._fetch_burst(view_tiles(z, cx, cy))
            load_tiles += n
            load_failed += failures
            load_wait_ms += ms

        self._record_map_load(load_tiles, load_failed, load_wait_ms)

        # 4. Idle until the end of this user's cycle.
        target = CYCLE_SECONDS * self.rng.uniform(0.8, 1.2)
        gevent.sleep(max(0.5, target - (time.monotonic() - started)))


# --------------------------------------------------------------------------
# Load shapes (rates are map loads per second; users = rate x CYCLE_SECONDS)
# --------------------------------------------------------------------------
def users_for(loads_per_sec):
    return max(1, math.ceil(loads_per_sec * RATE_MULTIPLIER * CYCLE_SECONDS))


def _build_steps():
    base = users_for(_env("BASE_LOADS_PER_SEC", 15.0, float))
    burst = users_for(_env("BURST_LOADS_PER_SEC", 45.0, float))
    ramp = _env("RAMP_SECONDS", 30.0, float)
    hold = _env("HOLD_SECONDS", 120.0, float)
    burst_hold = _env("BURST_HOLD_SECONDS", 60.0, float)

    stages = []  # (end_time, users, spawn_rate)
    t = 0.0
    # ramp to baseline and hold
    t += ramp + hold
    stages.append((t, base, max(1.0, base / ramp)))
    # ramp to burst and hold
    t += ramp + burst_hold
    stages.append((t, burst, max(1.0, (burst - base) / ramp)))
    # back to baseline
    t += ramp + hold / 2
    stages.append((t, base, max(1.0, (burst - base) / ramp)))
    return stages


def _build_stairs():
    start = _env("START_LOADS_PER_SEC", 15.0, float)
    step = _env("STEP_LOADS_PER_SEC", 5.0, float)
    count = _env("STAIR_STEPS", 8, int)
    ramp = _env("STEP_RAMP_SECONDS", 10.0, float)
    hold = _env("STEP_HOLD_SECONDS", 60.0, float)

    stages = []  # (end_time, users, spawn_rate)
    t = 0.0
    prev = 0
    for i in range(count):
        users = users_for(start + i * step)
        # the first step ramps up from zero over a longer time
        r = ramp * 3 if i == 0 else ramp
        t += r + hold
        stages.append((t, users, max(1.0, abs(users - prev) / r)))
        prev = users
    return stages


def _read_daily_rates():
    path = _env(
        "CSV_PATH",
        os.path.join(os.path.dirname(os.path.abspath(__file__)),
                     "Traffic_by_Response_Code.csv"),
    )
    with open(path, newline="") as handle:
        rows = list(csv.reader(handle))[1:]  # skip the "Time","2xx" header
    return [float(row[1]) for row in rows if len(row) >= 2]


if LOAD_SHAPE == "steps":
    _STEPS = _build_steps()
    _steps_watchdog = None

    def _watch_distributed_steps(runner, peak):
        while True:
            gevent.sleep(0.25)
            missing = len(runner.clients.missing)
            users = runner.user_count
            if missing or users > peak:
                logging.getLogger("locust").error(
                    "Stopping invalid load run: %d missing workers, %d reported users, peak target %d",
                    missing, users, peak,
                )
                runner.environment.process_exit_code = 1
                runner.stop()
                return

    @events.test_start.add_listener
    def _start_steps_watchdog(environment, **_kwargs):
        global _steps_watchdog
        if isinstance(environment.runner, MasterRunner):
            peak = max(users for _, users, _ in _STEPS)
            _steps_watchdog = gevent.spawn(_watch_distributed_steps, environment.runner, peak)

    @events.test_stopping.add_listener
    def _stop_steps_watchdog(environment, **_kwargs):
        global _steps_watchdog
        watchdog, _steps_watchdog = _steps_watchdog, None
        if watchdog is not None and watchdog is not gevent.getcurrent():
            watchdog.kill()

    class StepsShape(LoadTestShape):
        """Baseline -> burst -> baseline."""

        def tick(self):
            now = self.get_run_time()
            for end, users, rate in _STEPS:
                if now < end:
                    return users, rate
            return None

elif LOAD_SHAPE == "stairs":
    _STAIRS = _build_stairs()

    class StairsShape(LoadTestShape):
        """Equal user steps, each held, to find where latency or errors break."""

        def tick(self):
            now = self.get_run_time()
            for end, users, rate in _STAIRS:
                if now < end:
                    return users, rate
            return None

elif LOAD_SHAPE == "daily":
    _DAILY = _read_daily_rates()
    _SAMPLE_SECONDS = _env("DAILY_SAMPLE_SECONDS", 1.0, float)

    class DailyShape(LoadTestShape):
        """Replay the console CSV (5-minute points) compressed in time."""

        def tick(self):
            index = int(self.get_run_time() / _SAMPLE_SECONDS)
            if index >= len(_DAILY):
                return None
            users = users_for(_DAILY[index])
            return users, max(5.0, users / _SAMPLE_SECONDS)
