#!/usr/bin/env python3
"""Generate `snippets/data-gaps.mdx` from the live index.

The coverage page's gap disclosure is MEASURED, never hand-maintained: every
number in the generated snippet comes from one of the queries below, run
against ClickHouse at generation time. Re-run this after a backfill and healed
windows drop out of the table on their own.

Usage:
    CLICKHOUSE_URL='http://user:pass@host:8123/' python3 scripts/gen-data-gaps.py
    python3 scripts/gen-data-gaps.py --json out.json    # also dump raw measurements

`CLICKHOUSE_URL` needs SELECT on `solana_swaps.*` and `system.tables` only —
`dexploit_ro_user` is sufficient. It does NOT need `system.parts`.

The generated snippet is committed. `scripts/build-llms-full.sh` inlines it into
llms-full.txt through the normal snippet mechanism, and only re-runs this script
when `REGEN_DATA_GAPS=1` is set, so a docs build never depends on database
reachability.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone

# A venue that goes quiet for a single hour is usually a thin venue with no
# SOL-quoted trades that hour, not an ingestion failure. Two or more
# consecutive hours of silence on a venue whose median hour carries thousands
# of rows is an outage. Only runs at or above this length are published.
MIN_GAP_HOURS = 2

# An hour carrying under this fraction of the venue's median hour is reported
# as "degraded" rather than absent — the census definition from #690.
LOW_FRACTION = 0.1

# The eight live candle tables, newest-resolution first. Spelled out rather
# than matched with `ohlcv_%` on purpose: the database also holds stale
# `ohlcv_*_dup379_backup` tables.
OHLCV_TABLES = [
    "ohlcv_1s",
    "ohlcv_30s",
    "ohlcv_1m",
    "ohlcv_5m",
    "ohlcv_15m",
    "ohlcv_1h",
    "ohlcv_4h",
    "ohlcv_1d",
]

# Per-venue hourly census. `absent` counts hours between a venue's first and
# last indexed hour that carry no rows at all; hours before a venue was added
# are never counted against it.
#
# COST: this is a full scan of `pump_swaps` — 3.2 B rows, 1.33 TiB, ~17 s wall,
# measured 2026-09-10. It reads only `dex` and `timestamp`, so ClickHouse touches
# two columns rather than the row, which is what keeps it to seconds. It is still
# far too heavy for a request path or a timer: keep `REGEN_DATA_GAPS` OFF on every
# scheduled and CI path and run this by hand when a backfill lands.
Q_CENSUS = """
WITH hourly AS (
  SELECT dex, toStartOfHour(timestamp) AS h, count() AS n
  FROM solana_swaps.pump_swaps
  GROUP BY dex, h
),
med AS (SELECT dex, median(n) AS m FROM hourly GROUP BY dex)
SELECT h.dex AS venue,
       toString(min(h.h)) AS first_hour,
       toString(max(h.h)) AS last_hour,
       dateDiff('hour', min(h.h), max(h.h)) + 1 AS expected_hours,
       count() AS observed_hours,
       (dateDiff('hour', min(h.h), max(h.h)) + 1) - count() AS hours_absent,
       countIf(h.n < {low} * m.m) AS hours_degraded,
       round(any(m.m)) AS median_rows_per_hour
FROM hourly h INNER JOIN med m ON h.dex = m.dex
GROUP BY h.dex
ORDER BY hours_absent DESC, venue
FORMAT JSON
"""

# Contiguous absent windows, derived from the gaps between consecutive indexed
# hours. Venues that share an ingestor fail together, so windows are grouped by
# their exact (start, end) and carry the full venue list.
Q_GAPS = """
WITH hourly AS (
  SELECT dex, toStartOfHour(timestamp) AS h
  FROM solana_swaps.pump_swaps
  GROUP BY dex, h
),
arr AS (SELECT dex, arraySort(groupArray(h)) AS hs FROM hourly GROUP BY dex),
gaps AS (
  SELECT dex, arrayJoin(arrayFilter(x -> tupleElement(x, 3) > 0,
    arrayMap((a, b) -> (a, b, dateDiff('hour', a, b) - 1),
             arraySlice(hs, 1, length(hs) - 1), arraySlice(hs, 2)))) AS g
  FROM arr
)
SELECT toString(tupleElement(g, 1) + INTERVAL 1 HOUR) AS gap_start,
       toString(tupleElement(g, 2)) AS resumed,
       tupleElement(g, 3) AS hours,
       arraySort(groupArray(dex)) AS venues,
       max(dateDiff('hour', tupleElement(g, 2), now())) AS age_hours
FROM gaps
WHERE hours >= {min_gap}
GROUP BY gap_start, resumed, hours
ORDER BY gap_start
FORMAT JSON
"""

# The oldest indexed swap is not the day coverage became complete: the index
# opened with a trickle of pump.fun rows (tens a day, 2026-04-08 → 04-15), and
# the venues were added over the following week. "Full coverage" is the first
# day carrying at least FULL_FRACTION of the median day over the first
# FULL_WINDOW_DAYS — measured 2026-09-29: median 13.3 M rows/day, 04-22 at 0.61,
# 04-23 at 1.00.
#
# COST: reads the first FULL_WINDOW_DAYS of `pump_swaps` only (the timestamp
# minmax index prunes the rest): ~756 M rows, ~10 s, measured 2026-09-29.
FULL_FRACTION = 0.75
FULL_WINDOW_DAYS = 60
Q_DAILY_START = """
SELECT toString(toDate(timestamp)) AS d, count() AS n
FROM solana_swaps.pump_swaps
WHERE timestamp < (SELECT min(timestamp) FROM solana_swaps.pump_swaps) + INTERVAL {days} DAY
GROUP BY d
ORDER BY d
FORMAT JSON
"""

# Retention ladder + the oldest bar actually held, per timeframe. The oldest
# bar is read from the table itself, NOT from `system.parts.min_time` — a live
# `ohlcv_1s` part reports a 1970-01-01 `min_time` while holding no row older
# than 2026-06-11 (#719).
Q_CANDLE_BOUNDS = """
SELECT '{table}' AS tbl,
       toString(min(timestamp)) AS oldest,
       toString(max(timestamp)) AS newest,
       count() AS rows
FROM solana_swaps.{table}
FORMAT JSON
"""

Q_TTL = """
SELECT name,
       toInt32OrNull(extract(engine_full, 'toIntervalDay\\\\((\\\\d+)\\\\)')) AS ttl_days
FROM system.tables
WHERE database = 'solana_swaps' AND name IN ({tables})
FORMAT JSON
"""

VENUE_LABELS = {
    "pumpfun": "Pump.fun",
    "pumpswap": "PumpSwap",
    "raydium_amm": "Raydium AMM v4",
    "raydium_clmm": "Raydium CLMM",
    "raydium_cpmm": "Raydium CPMM",
    "orca": "Orca Whirlpools",
    "meteora_damm_v2": "Meteora DAMM v2",
    "meteora_dbc": "Meteora DBC",
    "meteora_dlmm": "Meteora DLMM",
    "meteora_pools": "Meteora Pools",
    "bisonfi": "BisonFi",
    "goonfi": "GoonFi",
    "solfi_v2": "SolFi V2",
    "zerofi": "ZeroFi",
    "humidifi": "HumidiFi",
    "scorch": "Scorch",
}

TIMEFRAME_LABELS = {
    "ohlcv_1s": "1s",
    "ohlcv_30s": "30s",
    "ohlcv_1m": "1m",
    "ohlcv_5m": "5m",
    "ohlcv_15m": "15m",
    "ohlcv_1h": "1h",
    "ohlcv_4h": "4h",
    "ohlcv_1d": "1d",
}


def split_credentials(url: str) -> tuple[str, dict[str, str]]:
    """Move `user:pass@` out of the URL and into ClickHouse's auth headers.

    `urllib` does NOT strip userinfo from a URL: it takes `user:pass@host` as
    the whole hostname and dies in DNS resolution with a bare
    `Name or service not known`. Dropping the credentials instead is worse than
    failing — the request then authenticates as `default`, which on this cluster
    is locked down, so you get an authentication error that looks like a
    password problem rather than a URL-parsing one.

    Both accepted spellings therefore end up in headers or query string:

        http://user:pass@host:8123/            -> headers (handled here)
        http://host:8123/?user=..&password=..  -> untouched, already in the query
    """
    parts = urllib.parse.urlsplit(url)
    headers: dict[str, str] = {}
    netloc = parts.netloc
    if "@" in netloc:
        userinfo, _, hostport = netloc.rpartition("@")
        user, _, password = userinfo.partition(":")
        if user:
            headers["X-ClickHouse-User"] = urllib.parse.unquote(user)
        if password:
            headers["X-ClickHouse-Key"] = urllib.parse.unquote(password)
        netloc = hostport
    endpoint = urllib.parse.urlunsplit(
        (parts.scheme, netloc, parts.path, parts.query, parts.fragment)
    )
    # Belt and braces: if any userinfo survived, fail loudly rather than let
    # urllib turn it into a hostname and report a confusing DNS error.
    if "@" in urllib.parse.urlsplit(endpoint).netloc:
        raise SystemExit(f"could not strip credentials from CLICKHOUSE_URL: {endpoint}")
    return endpoint, headers


def query(url: str, sql: str) -> list[dict]:
    """Run one SELECT and return its rows. Any non-SELECT is refused here."""
    if not sql.lstrip().upper().startswith(("SELECT", "WITH")):
        raise ValueError("gen-data-gaps issues read-only queries only")
    endpoint, headers = split_credentials(url)
    req = urllib.request.Request(endpoint, data=sql.encode(), method="POST", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=300) as resp:
            return json.loads(resp.read().decode())["data"]
    except urllib.error.HTTPError as e:
        # ClickHouse puts the real diagnosis in the body; a bare "HTTP 500" is
        # useless when a query has a dozen clauses.
        raise SystemExit(f"clickhouse rejected the query:\n{e.read().decode()[:800]}") from e


def day(ts: str) -> str:
    """`2026-05-18 10:00:00` -> `2026-05-18`."""
    return ts.split(" ")[0]


def hour(ts: str) -> str:
    """`2026-05-18 10:00:00` -> `2026-05-18 10:00Z`."""
    d, t = ts.split(" ")
    return f"{d} {t[:5]}Z"


def duration(hours: int) -> str:
    if hours < 24:
        return f"{hours} h"
    days, rem = divmod(hours, 24)
    return f"{days} d {rem} h" if rem else f"{days} d"


def venue_list(venues: list[str], live: set[str]) -> str:
    """Collapse a venue set to something a reader can scan. `live`: the venues that had data when the gap began."""
    if live and live <= set(venues):
        return "**every venue**"
    families = {
        "raydium": {"raydium_amm", "raydium_clmm", "raydium_cpmm"},
        "meteora": {"meteora_damm_v2", "meteora_dbc", "meteora_dlmm", "meteora_pools"},
    }
    got = set(venues)
    for name, members in families.items():
        if got == members:
            return f"all {name.capitalize()} venues"
    return ", ".join(f"`{v}`" for v in venues)


def full_coverage_day(daily: list[dict]) -> str:
    """The first day at or above FULL_FRACTION of the median day (see Q_DAILY_START)."""
    counts = sorted(int(r["n"]) for r in daily)
    mid = len(counts) // 2
    median = counts[mid] if len(counts) % 2 else (counts[mid - 1] + counts[mid]) / 2
    return next(r["d"] for r in daily if int(r["n"]) >= FULL_FRACTION * median)


def render(census, gaps, ladder, generated_at: str, full_from: str) -> str:
    swap_start = min(day(r["first_hour"]) for r in census)
    oldest_candle = min(r["oldest"] for r in ladder if r["oldest"])

    out: list[str] = []
    w = out.append

    w("{/* GENERATED by scripts/gen-data-gaps.py — do not edit by hand. */}")
    w("")
    w("## Where the data starts")
    w("")
    w("| Data | Starts | Notes |")
    w("| --- | --- | --- |")
    w(
        f"| Swaps (`/swaps*`) | **{swap_start}** | Complete from **{full_from}**. "
        "The table below has the start date of each venue. Swaps do not expire. |"
    )
    w(
        f"| Candles (`/api/v1/candles`) | **{day(oldest_candle)}** | Short timeframes are "
        "kept for a limited time; see the next table. |"
    )
    w(
        "| Token creator (`creator`, `/deployer/{wallet}`) | **2026-05-26** | Tokens "
        "that first traded before this date usually have no `creator`. |"
    )
    w("")
    w("`GET /api/v1/stats` returns the oldest candle we hold as `oldest_candle`.")
    w("")
    w("### Start date per venue")
    w("")
    w("| Venue | Swaps since |")
    w("| --- | --- |")
    for r in sorted(census, key=lambda r: r["first_hour"]):
        label = VENUE_LABELS.get(r["venue"], r["venue"])
        w(f"| {label} (`{r['venue']}`) | {day(r['first_hour'])} |")
    w("")
    w("### How long candles are kept")
    w("")
    w("| Timeframe | Kept for |")
    w("| --- | --- |")
    for row in ladder:
        ttl = row.get("ttl_days")
        w(f"| `{TIMEFRAME_LABELS[row['tbl']]}` | {f'{ttl} days' if ttl else 'Always'} |")
    w("")
    w("For the full history of a pool, use `1d`.")
    w("")
    w("## Known data gaps")
    w("")
    if not gaps:
        w(f"No gap of {MIN_GAP_HOURS} hours or more was open on {generated_at}.")
        w("")
    else:
        w(
            f"In these windows we have no swaps for the venues named. The list holds every "
            f"gap of {MIN_GAP_HOURS} hours or more as of **{day(generated_at)}**. Later gaps are not "
            "listed, and a gap can be filled after that date."
        )
        w("")
        w("| Window (UTC) | Duration | Venues |")
        w("| --- | --- | --- |")
        for g in gaps:
            start, resumed = hour(g["gap_start"]), hour(g["resumed"])
            live = {r["venue"] for r in census if r["first_hour"] <= g["gap_start"]}
            w(
                f"| {start} → {resumed} | {duration(int(g['hours']))} | "
                f"{venue_list(g['venues'], live)} |"
            )
        w("")
    return "\n".join(out) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--output",
        default="snippets/data-gaps.mdx",
        help="snippet to write (default: snippets/data-gaps.mdx)",
    )
    ap.add_argument("--json", help="also write the raw measurements here")
    args = ap.parse_args()

    url = os.environ.get("CLICKHOUSE_URL", "").strip()
    if not url:
        print(
            "CLICKHOUSE_URL is unset. This script measures the live index; it has no "
            "offline mode.\nThe committed snippet stays valid until you re-run it.",
            file=sys.stderr,
        )
        return 2

    root = pathlib.Path(__file__).resolve().parent.parent
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%MZ")

    census = query(url, Q_CENSUS.format(low=LOW_FRACTION))
    gaps = query(url, Q_GAPS.format(min_gap=MIN_GAP_HOURS))

    ttl_rows = query(
        url, Q_TTL.format(tables=",".join(f"'{t}'" for t in OHLCV_TABLES))
    )
    ttls = {r["name"]: r["ttl_days"] for r in ttl_rows}
    ladder = []
    for table in OHLCV_TABLES:
        row = query(url, Q_CANDLE_BOUNDS.format(table=table))[0]
        row["ttl_days"] = ttls.get(table)
        ladder.append(row)

    daily = query(url, Q_DAILY_START.format(days=FULL_WINDOW_DAYS))
    full_from = full_coverage_day(daily)

    snippet = render(census, gaps, ladder, generated_at, full_from)
    out_path = root / args.output
    out_path.write_text(snippet)
    try:
        shown = out_path.relative_to(root)
    except ValueError:
        shown = out_path  # --output outside the repo (a dry run)
    print(f"wrote {shown} ({len(gaps)} gap windows)", file=sys.stderr)

    if args.json:
        pathlib.Path(args.json).write_text(
            json.dumps(
                {
                    "generated_at": generated_at,
                    "census": census,
                    "gaps": gaps,
                    "ladder": ladder,
                    "daily_start": daily,
                    "full_coverage_from": full_from,
                },
                indent=2,
            )
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
