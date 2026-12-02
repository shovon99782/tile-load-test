#!/usr/bin/env python3
"""Write a Markdown summary of one load test from its tile log files.

    python3 summarize_tiles.py results/tiles_20261122_153348.csv

Reads the log plus its per-worker files (FILE.1, FILE.2, ...) and writes
FILE with "tiles_" replaced by "summary_" and the extension set to .md
(results/summary_20261122_153348.md). run_ui.sh calls this when Locust exits.
Standard library only.
"""
import collections
import glob
import os
import sys

WINDOW = 30  # seconds per timeline row


def pct(sorted_values, p):
    if not sorted_values:
        return 0
    return sorted_values[max(int(len(sorted_values) * p / 100) - 1, 0)]


def load(base):
    rows = []
    files = [base] + sorted(
        glob.glob(glob.escape(base) + ".*"),
        key=lambda f: int(f.rsplit(".", 1)[1]) if f.rsplit(".", 1)[1].isdigit() else 0,
    )
    files = [f for f in files if os.path.isfile(f)]
    for path in files:
        with open(path) as fh:
            for line in fh:
                parts = line.rstrip("\n").split(",")
                if len(parts) < 8 or parts[0] == "unix_time":
                    continue
                try:
                    rows.append(
                        (float(parts[0]), int(parts[1]), int(parts[2]), int(parts[3]),
                         parts[4] == "1", int(parts[5]), float(parts[6]), int(parts[7]),
                         parts[8] if len(parts) > 8 else "none",
                         parts[9] if len(parts) > 9 else "none")
                    )
                except ValueError:
                    continue
    return rows, files


def table(headers, body):
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in body]
    return "\n".join(out)


def label(code):
    return {0: "0 (client timeout / connection failure)"}.get(code, str(code))


def summarize(base):
    rows, files = load(base)
    if not rows:
        return None
    times = [r[0] for r in rows]
    t0, t1 = min(times), max(times)
    dur = max(t1 - t0, 1.0)
    waits = sorted(r[6] for r in rows)
    ok_waits = sorted(r[6] for r in rows if r[5] == 200)
    status = collections.Counter(r[5] for r in rows)
    n = len(rows)
    errors = n - status.get(200, 0)

    env = " ".join(
        f"{k}={os.environ[k]}"
        for k in ("SEED", "COLD_PCT", "LOAD_SHAPE", "PROCESSES", "RATE_MULTIPLIER")
        if os.environ.get(k)
    )
    stamp = os.path.basename(base)
    out = [f"# Load test summary: {stamp}", ""]
    out.append(f"Settings: {env or 'defaults'}")
    out.append(f"Raw data: {len(files)} tile log file(s) from `{os.path.basename(base)}*`. "
               "Only per-request tile logs are summarised here (no Locust HTML/stats).")
    out += ["", "## Overall", "",
            f"- Duration: about {dur:.0f} s",
            f"- Requests: {n:,} (about {n / dur:.0f} requests/s average)",
            f"- Failed (non-200): {errors:,} ({100 * errors / n:.1f}%)", ""]
    out.append(table(["Status", "Count", "Share"],
                     [(label(c), f"{k:,}", f"{100 * k / n:.0f}%")
                      for c, k in sorted(status.items(), key=lambda x: -x[1])]))
    out += ["", "Wait time (ms):", "",
            table(["p50", "p90", "p95", "p99", "max"],
                  [[f"{pct(waits, p):,.0f}" for p in (50, 90, 95, 99)] + [f"{waits[-1]:,.0f}"]])]
    if ok_waits:
        out += ["", "Successful (200) tiles only: " + ", ".join(
            f"p{p} {pct(ok_waits, p):,.0f} ms" for p in (50, 95, 99))]
    cold = sum(1 for r in rows if r[4])
    out += ["", f"Cold tiles: {cold:,} ({100 * cold / n:.0f}% of requests)"]

    # CDN (Cloudflare cf-cache-status; column absent in old logs -> "none")
    cdn = collections.Counter(r[8] for r in rows)
    if set(cdn) != {"none"}:
        cdn_waits = collections.defaultdict(list)
        for row in rows:
            cdn_waits[row[8]].append(row[6])
        body = []
        for status_name, count in cdn.most_common():
            latencies = sorted(cdn_waits[status_name])
            body.append((status_name, f"{count:,}", f"{100 * count / n:.1f}%",
                         f"{pct(latencies, 50):,.0f}", f"{pct(latencies, 95):,.0f}"))
        out += ["", "## CDN (cf-cache-status)", "",
                table(["Status", "Count", "Share", "p50 ms", "p95 ms"], body)]
        if cdn.get("dynamic"):
            out += ["", "DYNAMIC means Cloudflare forwarded the request to the origin "
                    "without a cache lookup."]

    # Cloudflare edge (cf-ray suffix; column absent in old logs -> "none")
    colo = collections.Counter(r[9] for r in rows)
    if set(colo) != {"none"}:
        colo_waits = collections.defaultdict(list)
        for row in rows:
            colo_waits[row[9]].append(row[6])
        body = []
        for name, count in colo.most_common():
            latencies = sorted(colo_waits[name])
            bad = sum(1 for row in rows if row[9] == name and row[5] != 200)
            body.append((name, f"{count:,}", f"{100 * count / n:.1f}%", f"{bad:,}",
                         f"{pct(latencies, 50):,.0f}", f"{pct(latencies, 95):,.0f}"))
        out += ["", "## Cloudflare edge (cf-ray)", "",
                table(["Edge", "Requests", "Share", "Failed", "p50 ms", "p95 ms"], body),
                "", "`none` = no response (timeout or connection failure) or no cf-ray header."]

    # By zoom
    zoom = collections.defaultdict(list)
    for r in rows:
        zoom[r[1]].append(r)
    body = []
    for z in sorted(zoom):
        zr = zoom[z]
        zw = sorted(r[6] for r in zr)
        zs = collections.Counter(r[5] for r in zr)
        bad = len(zr) - zs.get(200, 0)
        body.append((z, f"{len(zr):,}", f"{zs.get(200, 0):,}", f"{zs.get(502, 0):,}",
                     f"{zs.get(404, 0):,}", f"{bad:,}", f"{100 * bad / len(zr):.0f}%",
                     f"{pct(zw, 50):,.0f}", f"{pct(zw, 95):,.0f}"))
    out += ["", "## By zoom", "",
            table(["Zoom", "Requests", "200", "502", "404", "Failed", "Fail %", "p50 ms", "p95 ms"], body)]

    # Timeline
    buckets = collections.defaultdict(list)
    for r in rows:
        buckets[int((r[0] - t0) // WINDOW)].append(r)
    body = []
    for k in sorted(buckets):
        b = buckets[k]
        bw = sorted(r[6] for r in b)
        bad = sum(1 for r in b if r[5] != 200)
        hits = sum(1 for r in b if r[8] in ("hit", "stale", "updating", "revalidated"))
        body.append((f"{k * WINDOW}s", f"{len(b) / WINDOW:.0f}", f"{pct(bw, 50):,.0f}",
                     f"{pct(bw, 95):,.0f}", f"{bad:,}", f"{100 * hits / len(b):.0f}%"))
    out += ["", f"## Over time ({WINDOW} s windows)", "",
            table(["Window", "req/s", "p50 ms", "p95 ms", "errors", "CDN hit"], body)]

    peak = max(buckets, key=lambda k: len(buckets[k]))
    worst = max(buckets, key=lambda k: sum(1 for r in buckets[k] if r[5] != 200))
    out += ["", f"Peak load: about {len(buckets[peak]) / WINDOW:.0f} requests/s at {peak * WINDOW}s. "
                f"Most errors: {sum(1 for r in buckets[worst] if r[5] != 200):,} "
                f"in the window at {worst * WINDOW}s."]

    # Slowest and most-failing tiles
    slow = sorted(rows, key=lambda r: -r[6])[:10]
    out += ["", "## Slowest tiles", "",
            table(["Zoom", "X", "Y", "Status", "Wait ms"],
                  [(r[1], r[2], r[3], r[5], f"{r[6]:,.0f}") for r in slow])]
    failing = collections.Counter((r[1], r[2], r[3], r[5]) for r in rows if r[5] != 200)
    if failing:
        out += ["", "## Most frequently failing tiles", "",
                table(["Zoom", "X", "Y", "Status", "Times"],
                      [(*k, v) for k, v in failing.most_common(10)])]

    # Plain facts, no guessing about causes.
    out += ["", "## Notes", ""]
    if errors / n >= 0.01:
        out.append(f"- {100 * errors / n:.0f}% of requests failed; "
                   + ", ".join(f"{label(c)}: {k:,}" for c, k in status.most_common() if c != 200) + ".")
    else:
        out.append(f"- Error rate is low ({100 * errors / n:.2f}%).")
    out.append(f"- Median wait {pct(waits, 50):,.0f} ms, p95 {pct(waits, 95):,.0f} ms, p99 {pct(waits, 99):,.0f} ms.")
    if status.get(502):
        out.append("- 502s mean the proxy or origin gave up; compare their wait times with the "
                   "configured timeouts to see if they are timeouts.")
    if status.get(404):
        out.append("- 404s are listed above under failing tiles; check whether those tiles are expected to exist.")
    out.append("- For a like-for-like comparison with another run, keep SEED, PROCESSES and the load shape the same.")
    return "\n".join(out) + "\n"


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    base = sys.argv[1]
    text = summarize(base)
    if text is None:
        print(f"No tile requests in {base}*, no summary written.")
        return
    name = os.path.basename(base)
    name = name.replace("tiles_", "summary_", 1) if name.startswith("tiles_") else "summary_" + name
    path = os.path.join(os.path.dirname(os.path.abspath(base)), os.path.splitext(name)[0] + ".md")
    with open(path, "w") as fh:
        fh.write(text)
    print(f"Summary written to {path}")


if __name__ == "__main__":
    main()
