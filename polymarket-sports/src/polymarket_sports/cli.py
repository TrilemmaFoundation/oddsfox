"""Command line for the Polymarket World Cup pipeline: discover, backfill, fee-sample, build, export."""

import argparse
import csv
import json
import subprocess
import sys
import time
from collections import defaultdict
from decimal import Decimal

from .discovery import (
    CACHE,
    ROOT,
    SCOPE_COLUMNS,
    fetch_events,
    fixture_links,
    gate_issues,
    scope_rows,
)
from .export import export_edition
from .fees import MIN_CELL_FILLS, PERIODS, fee_check, load_periods, sample_markets
from .trades import TRADES_DIR, BackfillError, backfill, in_scope_markets, load_trades
from .warehouse import build_warehouse, competition, connect, data_directory

MANIFEST = ROOT / "data_reference" / "world_cup_2026.json"
SCOPE_CSV = ROOT / "data_reference" / "world_cup_2026_scope.csv"
SAMPLE_SEED = 20260713  # fixed, so a rerun draws the same receipts


def discover(cached: bool) -> int:
    manifest = json.loads(MANIFEST.read_text())
    if cached:
        events = json.loads(CACHE.read_text())
    else:
        events = fetch_events(manifest["tag_id"])
    # fixtures_csv is relative to the project root, so ../kalshi-sports resolves beside this repo.
    with (ROOT / manifest["fixtures_csv"]).open(newline="") as f:
        fixtures = list(csv.DictReader(f))
    rows = scope_rows(events, manifest, fixtures)
    links = fixture_links(events, fixtures, manifest["team_code_aliases"])
    issues = gate_issues(events, rows, fixtures, links)
    if issues:
        for issue in issues:
            print(f"Gate failed: {issue}", file=sys.stderr)
        print("Snapshot not written.", file=sys.stderr)
        return 1
    if not cached:  # cache only once the gate has passed, so a failed run leaves the old cache
        CACHE.parent.mkdir(parents=True, exist_ok=True)
        CACHE.write_text(json.dumps(events))
    with SCOPE_CSV.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=SCOPE_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    by_slug = {e["slug"]: e for e in events}
    linked = len(set(links.values()))
    included = [r for r in rows if r["status"] == "included"]
    gaps = [r for r in rows if r["status"] == "gap"]
    by_kind = defaultdict(lambda: [0, 0])
    for r in rows:
        by_kind[(r["status"], r["scope"])][0] += 1
        by_kind[(r["status"], r["scope"])][1] += r["markets"]
    moneyline = sum(
        m.get("sportsMarketType") == "moneyline"
        for r in included
        if r["scope"] == "fixture"
        for m in by_slug[r["event_slug"]].get("markets") or []
    )

    print(f"Events {len(rows)}, markets {sum(r['markets'] for r in rows)} -> {SCOPE_CSV}")
    print("By status and scope (events, markets):")
    for (status, scope), (n_events, n_markets) in sorted(by_kind.items()):
        print(f"  {status:9} {scope:13} {n_events:5} {n_markets:7}")
    print(f"Fixtures linked: {linked} of {len(fixtures)}")
    print(
        f"Moneyline markets in included fixture events: {moneyline} (expected {3 * len(fixtures)})"
    )
    print(f"Gap rows: {len(gaps)}")
    for r in gaps:
        title = by_slug[r["event_slug"]].get("title")
        print(f"  {r['event_slug']} | {title} | volume {r['volume_contracts']} | {r['reason']}")
    print(
        "In-scope unresolved markets: "
        f"{sum(r['unresolved_markets'] for r in included)}; "
        "non-binary settlements: "
        f"{sum(r['non_binary_settlements'] for r in included)}"
    )
    return 1 if gaps else 0


def _in_scope(manifest: dict, pilot: bool) -> list[dict]:
    with SCOPE_CSV.open(newline="") as f:
        scope = list(csv.DictReader(f))
    markets = in_scope_markets(json.loads(CACHE.read_text()), scope)
    if not pilot:
        return markets
    by_slug = {m["market_slug"]: m for m in markets}
    missing = [s for s in manifest["pilot"] if s not in by_slug]
    if missing:
        raise SystemExit(f"pilot markets not in scope: {missing}")
    return [by_slug[s] for s in manifest["pilot"]]


def backfill_cmd(pilot: bool) -> int:
    manifest = json.loads(MANIFEST.read_text())
    markets = _in_scope(manifest, pilot)
    names = {m["condition_id"]: m["market_slug"] for m in markets}
    t0 = time.monotonic()
    try:
        results = backfill(markets)
    except KeyboardInterrupt:
        print("Interrupted; a rerun resumes from the checkpoints.", file=sys.stderr)
        return 130
    except BackfillError as e:
        print(f"Backfill failed: {e}", file=sys.stderr)
        return 1
    elapsed = time.monotonic() - t0
    print(
        f"{'market':<56} {'rows':>8} {'dupes':>6} {'pages':>7} {'sec':>8} {'sum size':>16} "
        f"{'volume':>16} {'ratio':>10} result"
    )
    all_ok, fetched_rows, fetched_contracts = True, 0, Decimal(0)
    total_rows, total_contracts = 0, Decimal(0)
    for res in results:
        all_ok &= res["passes"]
        total_rows += res["rows"]
        total_contracts += res["contracts"]
        if not res["cached"]:
            fetched_rows += res["rows"]
            fetched_contracts += res["contracts"]
        pages = "cached" if res["cached"] else str(res["pages"])
        secs = "-" if res["cached"] else f"{res['seconds']:.1f}"
        ratio = "-" if res["ratio"] is None else f"{res['ratio']:.6f}"
        volume = "-" if res["volume"] is None else f"{res['volume']:,.2f}"
        verdict = "no reference" if res["volume"] is None else "pass" if res["passes"] else "FAIL"
        print(
            f"{names[res['condition_id']][:56]:<56} {res['rows']:>8} {res['duplicates']:>6} "
            f"{pages:>7} {secs:>8} {res['contracts']:>16,.2f} {volume:>16} "
            f"{ratio:>10} {verdict}",
            file=sys.stdout if res["passes"] or pilot else sys.stderr,
        )
    if fetched_rows and elapsed:
        rate = fetched_rows / elapsed
        print(f"Fetched {fetched_rows:,} rows in {elapsed:.1f}s: {rate:,.1f} rows/s")
        if pilot and total_rows:
            full = _in_scope(manifest, False)
            volume = sum(Decimal(str(m["volume"] or 0)) for m in full)
            per_row = total_contracts / total_rows
            est_rows = float(volume / per_row)
            print(
                f"Estimate for {len(full)} in-scope markets: {volume:,.0f} contracts at "
                f"{per_row:,.1f} contracts/row = {est_rows:,.0f} rows, "
                f"about {est_rows / rate / 3600:,.1f} h at this rate"
            )
    return 0 if all_ok else 1


def fee_sample_cmd(pilot: bool, n: int) -> int:
    manifest = json.loads(MANIFEST.read_text())
    markets = _in_scope(manifest, pilot)
    periods = load_periods()
    # Markets with no feeType have no trades (checked: 26 in scope), so only feeTypes are checked.
    unmeasured = sorted(
        {str(m["fee_type"]) for m in markets if m["fee_type"]} - set(periods["fee_types"])
    )
    if unmeasured:
        print(
            f"Fee types with no measured periods: {', '.join(unmeasured)}. Add them to "
            "polymarket_fee_periods.json or leave those markets out; nothing is guessed.",
            file=sys.stderr,
        )
        return 1
    t0 = time.monotonic()
    sample = sample_markets(markets, n, SAMPLE_SEED, load_trades)
    rows = (r for m in markets for r in load_trades(m["condition_id"]))
    report = fee_check(sample, rows, markets, periods=periods)
    print(f"Sampled {report['txs']} transactions in {time.monotonic() - t0:.1f}s")
    print(f"Taker fills in the sample: {report['fills']:,}")
    print(
        "Stratified draw, unweighted: the dollar figures below are sample totals, not population "
        "estimates."
    )
    print(
        f"{'fee type':<16} {'fills':>8} {'sample formula $':>18} {'sample chain $':>18} "
        f"{'ratio':>10} result"
    )
    ok = (
        report["unmatched_fills"] == 0
        and report["rows_without_fill"] == 0
        and report["price_mismatch"] == 0
    )
    for fee_type, s in sorted(report["by_fee_type"].items(), key=lambda kv: str(kv[0])):
        ok &= s["pass"]
        ratio = "-" if s["ratio"] is None else f"{s['ratio']:.6f}"
        print(
            f"{str(fee_type):<16} {s['fills']:>8,} {s['formula']:>18,.4f} {s['chain']:>18,.4f} "
            f"{ratio:>10} {'pass' if s['pass'] else 'FAIL'}"
        )
    print(f"{'fee type':<16} {'month':<8} {'fills':>8} {'ratio':>10} {'ratio high':>11} result")
    small = []
    for (fee_type, month), s in sorted(report["by_cell"].items(), key=lambda kv: str(kv[0])):
        if s["fills"] < MIN_CELL_FILLS:
            small.append(f"{fee_type} {month} ({s['fills']})")
            continue
        ok &= s["pass"]
        ratio = "-" if s["ratio"] is None else f"{s['ratio']:.6f}"
        high = "-" if s["ratio_high"] is None else f"{s['ratio_high']:.6f}"
        print(
            f"{str(fee_type):<16} {month:<8} {s['fills']:>8,} {ratio:>10} {high:>11} "
            f"{'pass' if s['pass'] else 'FAIL'}"
        )
    print(f"Cells under {MIN_CELL_FILLS} no-builder fills, not gated: {', '.join(small) or 'none'}")
    w = report["window"]
    if w["fills"]:
        print(
            f"Change-window fills (low-high band, 0.03 to 0.05): {w['fills']}; "
            f"{'pass' if w['pass'] else 'FAIL'}"
        )
    ok &= w["pass"] or not w["fills"]
    by_version = report["rows_without_fill_by_version"]
    print(
        f"Unmatched fills: {report['unmatched_fills']}; trade rows without a fill: "
        f"V1 {by_version['V1']}, V2 {by_version['V2']}; fills whose cash/shares differ from the "
        f"row price: {report['price_mismatch']}"
    )
    if report["undecoded_orderfilled"]:
        seen = ", ".join(f"{a} x{c}" for a, c in sorted(report["undecoded_orderfilled"].items()))
        print(f"OrderFilled logs from undecoded emitters (report only): {seen}")
    if report["unchecked_fee_types"]:
        print(f"Fee types with no checked fills: {', '.join(report['unchecked_fee_types'])}")
        ok = False
    b = report["builder"]
    share = "-" if b["share"] is None else f"{b['share']:.4%}"
    print(
        f"Builder-routed fills: {b['fills']}; residual (chain - formula) {b['extra']:,.4f} = "
        f"{share} of {report['chain_taker_total']:,.4f} sample on-chain taker fees; "
        f"residuals below -$0.00002 (the 1e-5 floor allowed): {b['negative']}"
    )
    ok &= b["negative"] == 0
    routed = [r for r in report["records"] if r["routed"] and r["chain"] > 0]
    if routed:
        ratios = sorted((r["chain"] - r["formula"]) / (r["size"] * r["price"]) for r in routed)
        print(
            "Builder residual / notional (sample): "
            f"min {ratios[0]:.4%}, median {ratios[len(ratios) // 2]:.4%}, max {ratios[-1]:.4%}"
        )
    months: dict[str, list] = defaultdict(lambda: [0, Decimal(0), Decimal(0)])
    for r in report["records"]:
        acc = months[r["month"]]
        acc[2] += r["chain"]
        if r["routed"]:
            acc[0] += 1
            acc[1] += r["chain"] - r["formula"]
    for month in sorted(months):
        routed_n, extra, chain = months[month]
        pct = f"{extra / chain:.4%}" if chain else "-"
        print(f"  builder {month}: {routed_n} routed fills, sample residual {extra:,.4f} = {pct}")
    return 0 if ok else 1


def build_cmd() -> int:
    build_warehouse(
        data_directory(),
        catalog=CACHE,
        scope=SCOPE_CSV,
        trades=TRADES_DIR,
        periods=PERIODS,
        manifest=MANIFEST,
    )
    return 0


def export_cmd() -> int:
    root = data_directory()
    with connect(root, read_only=True) as db:
        print(export_edition(db, root, competition(MANIFEST)), flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="polymarket-sports")
    commands = parser.add_subparsers(dest="command", required=True)
    cmd = commands.add_parser("discover", help="Write the scope snapshot and print a summary")
    cmd.add_argument("--cached", action="store_true", help=f"reuse {CACHE} instead of fetching")
    bf = commands.add_parser("backfill", help="Backfill taker trades for in-scope markets")
    bf.add_argument("--pilot", action="store_true", help="only the manifest's pilot markets")
    fs = commands.add_parser("fee-sample", help="Check the fee formula against sampled receipts")
    fs.add_argument("--pilot", action="store_true", help="only the manifest's pilot markets")
    fs.add_argument("--n", type=int, default=20000, help="transactions to sample")
    commands.add_parser("build", help="Load the warehouse and run dbt build, tests included")
    commands.add_parser("export", help="Write the loss edition under data/editions")
    args = parser.parse_args(argv)
    if args.command == "discover":
        if args.cached and not CACHE.exists():
            parser.error(f"no cache at {CACHE}; run discover without --cached first")
        return discover(args.cached)
    if args.command in ("build", "export"):
        try:
            return build_cmd() if args.command == "build" else export_cmd()
        except (RuntimeError, ValueError, subprocess.CalledProcessError) as e:
            print(f"{args.command} failed: {e}", file=sys.stderr)
            return 1
    if args.command == "backfill":
        return backfill_cmd(args.pilot)
    return fee_sample_cmd(args.pilot, args.n)


if __name__ == "__main__":
    sys.exit(main())
