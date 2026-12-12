"""Compare the backfill modes on a local replay or a bounded archived Kalshi cohort."""

from __future__ import annotations

import argparse
import json
import resource
import socket
import subprocess
import sys
import time
from contextlib import contextmanager, nullcontext
from dataclasses import asdict, replace
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from threading import Event, Lock, Thread
from urllib.parse import parse_qs, urlsplit

from kalshi_soccer import api as http
from kalshi_soccer.cli import pilot_markets
from kalshi_soccer.config import competition, timestamp
from kalshi_soccer.discovery import cached_markets
from kalshi_soccer.history import Window, ingest, prepare_plan, windows_for_market
from kalshi_soccer.observability import Progress, _spill_bytes
from kalshi_soccer.warehouse import Bronze, connect, exclusive_writer, initialize

BASELINE = ("stdlib", 0)
MODES = (BASELINE, ("pooled", 0), ("stdlib", 1), ("pooled", 1))
ARCHIVED_TRADES = "/historical/trades"
START = timestamp("2026-07-19T18:55:00Z")
MAX_ATTEMPTS = 512
LIVE_TRADE_WINDOW_SECONDS = 3 * 60


class BoundedKalshi(http.Kalshi):
    def __init__(self, rate, transport):
        super().__init__(rate, transport)
        self.budget_lock = Lock()
        self.remaining = MAX_ATTEMPTS

    def _request(self, url, path):
        with self.budget_lock:
            if self.remaining == 0:
                raise RuntimeError("Benchmark request budget exhausted")
            self.remaining -= 1
        return super()._request(url, path)


def replay_windows():
    for index in range(96):
        ticker = f"AUDIT-{index:03d}"
        dataset = "candles" if index % 3 else "trades"
        endpoint = (
            f"/historical/markets/{ticker}/candlesticks"
            if dataset == "candles"
            else ARCHIVED_TRADES
        )
        yield Window(dataset, ticker, endpoint, START, START + 600, Decimal("10"))


class ReplayHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        super().setup()
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def log_message(self, *_):
        pass

    def do_GET(self):
        parsed = urlsplit(self.path)
        params = parse_qs(parsed.query)
        time.sleep(0.02)
        if parsed.path.endswith("/candlesticks"):
            candles = [
                {
                    "end_period_ts": START + 60 * minute,
                    "price": {"open_dollars": "0.1200"},
                    "volume_fp": "4.29",
                }
                for minute in range(1, 11)
            ]
            response = {"ticker": parsed.path.split("/")[-2], "candlesticks": candles}
        else:
            ticker = params["ticker"][0]
            second_page = "cursor" in params
            response = {
                "trades": [
                    {
                        "ticker": ticker,
                        "trade_id": f"{ticker}-{i}",
                        "created_time": "2026-07-19T18:59:00Z",
                        "count_fp": "1.01",
                        "yes_price_dollars": "0.1200",
                        "no_price_dollars": "0.8800",
                    }
                    for i in (range(9, 20) if second_page else range(10))
                ],
                "cursor": "" if second_page else "page-two",
            }
        data = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@contextmanager
def replay_server():
    with ThreadingHTTPServer(("127.0.0.1", 0), ReplayHandler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


def archived_windows(root):
    markets = cached_markets(root)
    api = BoundedKalshi(6, "stdlib")
    cutoffs = api.get("/historical/cutoff")
    api.close()
    market_cutoff = timestamp(cutoffs["market_settled_ts"])
    ranked = sorted(
        markets.values(),
        key=lambda market: (
            -Decimal(market.get("volume_fp", "0")),
            market["ticker"],
        ),
    )
    windows = {}
    counts = {"candles": 0, "trades": 0}

    def add(window):
        if window.dataset == "trades":
            window = replace(
                window, start_ts=max(window.start_ts, window.end_ts - LIVE_TRADE_WINDOW_SECONDS)
            )
        if window.key not in windows and window.endpoint.startswith("/historical/"):
            windows[window.key] = window
            counts[window.dataset] += 1

    for market, bounds in pilot_markets(markets, competition()):
        for window in windows_for_market(market, cutoffs, pilot=bounds):
            add(window)
    for market in ranked:
        if counts["candles"] >= 64 and counts["trades"] >= 32:
            break
        if not market.get("settlement_ts") or timestamp(market["settlement_ts"]) >= market_cutoff:
            continue
        closed = timestamp(market["close_time"]) // 60 * 60
        for window in windows_for_market(market, cutoffs, pilot=(closed - 600, closed)):
            if counts[window.dataset] < {"candles": 64, "trades": 32}[window.dataset]:
                add(window)
    if counts != {"candles": 64, "trades": 32}:
        raise RuntimeError(f"Unable to select the archived benchmark cohort: {counts}")
    return list(windows.values())


def results(root, client, elapsed, stats, sampled_spill):
    with connect(root, read_only=True) as db:
        coverage = db.execute("""
            select dataset, status, count(*), coalesce(sum(rows_loaded), 0)
            from ops.fetches where active and plan = 'full' group by all order by 1, 2
        """).fetchall()
        ledger = db.execute("""
            select work_key, status, rows_loaded
            from ops.fetches where active and plan = 'full' order by work_key
        """).fetchall()
        multipage = db.execute("""
            select count(*) from ops.fetches where dataset = 'trades' and attempts > 1 and rows_loaded > 0
        """).fetchone()[0]
        fingerprints = {}
        for dataset in ("candles", "trades"):
            exists = db.execute(
                """
                select count(*) from information_schema.tables
                where table_schema = 'bronze' and table_name = ?
            """,
                [dataset],
            ).fetchone()[0]
            if exists:
                fingerprints[dataset] = db.execute(f"""
                    with canonical as (
                        select entity_id, ticker, payload, endpoint from bronze.{dataset}
                        qualify row_number() over (partition by entity_id order by
                            starts_with(endpoint, '/historical/') desc, captured_at desc) = 1
                    )
                    select count(*), bit_xor(hash(entity_id, ticker, payload, endpoint)),
                           sum(hash(entity_id, ticker, payload, endpoint)) from canonical
                """).fetchone()
    done = sum(row[2] for row in coverage if row[1] in {"complete", "empty"})
    return {
        "elapsed_seconds": elapsed,
        "committed_windows_per_minute": done * 60 / elapsed,
        "coverage": coverage,
        "ledger": ledger,
        "canonical": fingerprints,
        "multi_page_trade_windows": multipage,
        "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "sampled_peak_spill_bytes": max(sampled_spill, default=0),
        "http": client.metrics(),
        "ingest": stats,
    }


def trial(args):
    input_data = json.loads(args.trial.read_text())
    root = args.trial.parent
    http.BASE_URL = input_data["url"]
    api = BoundedKalshi(input_data["rate"], input_data["transport"])
    windows = [Window(**{**row, "volume": Decimal(row["volume"])}) for row in input_data["windows"]]
    initialize(root)
    prepare_plan(root, "full", windows, {})
    bronze = Bronze(root)
    progress = Progress(root)
    stop = Event()
    peak = []

    def sample():
        while not stop.is_set():
            peak.append(_spill_bytes(root / "spill"))
            stop.wait(1)

    def checkpoint(db, stats):
        progress.metrics.update(http=api.metrics(), history=stats)
        progress.write(db, "backfill")

    thread = Thread(target=sample)
    thread.start()
    start = time.monotonic()
    try:
        stats = ingest(
            root,
            api,
            "full",
            bronze,
            prefetch_batches=input_data["prefetch"],
            on_checkpoint=checkpoint,
        )
        outcome = results(root, api, time.monotonic() - start, stats, peak)
    finally:
        stop.set()
        thread.join()
        api.close()
    (root / "outcome.json").write_text(json.dumps(outcome))


def compare(args, modes, windows, url, rate):
    rows = {mode: [] for mode in modes}
    for repeat in range(args.repeats):
        order = modes if repeat % 2 == 0 else modes[::-1]
        for transport, prefetch in order:
            with TemporaryDirectory(dir=args.scratch, prefix="trial-") as work:
                source = Path(work) / "trial.json"
                source.write_text(
                    json.dumps(
                        {
                            "windows": [asdict(window) for window in windows],
                            "url": url,
                            "transport": transport,
                            "prefetch": prefetch,
                            "rate": rate,
                        },
                        default=str,
                    )
                )
                subprocess.run([sys.executable, __file__, "--trial", str(source)], check=True)
                result = json.loads((source.parent / "outcome.json").read_text())
                rows[transport, prefetch].append(result)
    baseline = rows[BASELINE]
    expected = baseline[0]["canonical"]
    base_rate = median(r["committed_windows_per_minute"] for r in baseline)
    base_429 = sum(r["http"].get("http_429", 0) for r in baseline)
    summary = {}
    for mode, samples in rows.items():
        valid = all(
            r["canonical"] == expected
            and r["ledger"] == baseline[0]["ledger"]
            and r["multi_page_trade_windows"] > 0
            and sum(x[2] for x in r["coverage"] if x[1] in {"complete", "empty"}) == len(windows)
            for r in samples
        )
        throughput = median(r["committed_windows_per_minute"] for r in samples)
        summary[f"{mode[0]}/{mode[1]}"] = {
            "valid": valid,
            "median_windows_per_minute": throughput,
            "gain_fraction": throughput / base_rate - 1 if base_rate else None,
            "http_429": sum(r["http"].get("http_429", 0) for r in samples),
            "trials": samples,
        }
    if args.candidate:
        candidate = summary[f"{args.candidate[0]}/{args.candidate[1]}"]
        candidate["eligible_default"] = (
            summary["stdlib/0"]["valid"]
            and candidate["valid"]
            and base_rate > 0
            and candidate["gain_fraction"] >= 0.10
            and candidate["http_429"] <= base_429
        )
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch", type=Path)
    parser.add_argument("--idle-warehouse", type=Path)
    parser.add_argument("--candidate", nargs=2, metavar=("TRANSPORT", "PREFETCH"))
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--trial", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.trial:
        trial(args)
        return
    if not args.scratch or not args.output or args.repeats < 1:
        parser.error("--scratch, --output and a positive --repeats are required")
    if bool(args.idle_warehouse) != bool(args.candidate):
        parser.error("--idle-warehouse and --candidate are required together for live mode")
    if args.output.resolve().suffix != ".json":
        parser.error("--output must be a .json report path")
    if args.candidate:
        candidate = (args.candidate[0], int(args.candidate[1]))
        if candidate not in MODES[1:] or args.repeats != 3:
            parser.error("live comparison requires an optimized mode and three paired trials")
        args.candidate = candidate
    args.scratch.mkdir(parents=True, exist_ok=True)
    guard = exclusive_writer(args.idle_warehouse) if args.idle_warehouse else nullcontext()
    with guard:
        if args.idle_warehouse:
            modes = (BASELINE, args.candidate)
            windows = archived_windows(args.idle_warehouse)
            report = compare(args, modes, windows, http.BASE_URL, 6)
        else:
            with replay_server() as base:
                report = compare(args, MODES, list(replay_windows()), base, 30)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(f"Benchmark report: {args.output}")


if __name__ == "__main__":
    main()
