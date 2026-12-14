"""Command line for the Polymarket World Cup pipeline. Phase 1 has one command: discover."""

import argparse
import csv
import json
import sys
from collections import defaultdict

from .discovery import (
    CACHE,
    ROOT,
    SCOPE_COLUMNS,
    fetch_events,
    fixture_links,
    gate_issues,
    scope_rows,
)

MANIFEST = ROOT / "data_reference" / "world_cup_2026.json"
SCOPE_CSV = ROOT / "data_reference" / "world_cup_2026_scope.csv"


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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="polymarket-sports")
    commands = parser.add_subparsers(dest="command", required=True)
    cmd = commands.add_parser("discover", help="Write the scope snapshot and print a summary")
    cmd.add_argument("--cached", action="store_true", help=f"reuse {CACHE} instead of fetching")
    args = parser.parse_args(argv)
    if args.cached and not CACHE.exists():
        parser.error(f"no cache at {CACHE}; run discover without --cached first")
    return discover(args.cached)


if __name__ == "__main__":
    sys.exit(main())
