from __future__ import annotations

import json
import re
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from time import time
from uuid import uuid4

from .api import ApiError, Kalshi
from .config import exact_decimal, timestamp
from .history import market_history
from .warehouse import Bronze, bronze_record, connect, state


MATCH_STEM = re.compile(r"^\d{2}[A-Z]{3}\d{2}[A-Z]{6}")


def event_stem(ticker: str) -> str | None:
    match = MATCH_STEM.match(ticker.partition("-")[2])
    return match[0] if match else None


def classify_event(event: dict, config: dict, links: set[str]) -> tuple[str, str, str]:
    ticker = event["event_ticker"]
    series = event["series_ticker"]
    override = config["event_overrides"].get(ticker)
    if override:
        return override["status"], override["scope"], override["reason"]
    if series in config["excluded_series"]:
        return "excluded", "outside_scope", config["excluded_series"][series]
    metadata = event.get("product_metadata") or {}
    if metadata.get("competition") and metadata["competition"] != config["name"]:
        return "excluded", "outside_scope", f"Competition is {metadata['competition']}"
    if metadata.get("competition_scope", "").casefold() == "combo":
        return "excluded", "outside_scope", "Exchange combination"
    edition = re.search(r"\b20\d{2}\b", event.get("sub_title") or "")
    suffix = ticker.partition("-")[2]
    if edition and int(edition[0]) != config["year"]:
        return "excluded", "outside_scope", f"Edition is {edition[0]}"
    if event_stem(ticker):
        if not suffix.startswith(str(config["year"])[2:]):
            return "excluded", "outside_scope", "Fixture event is from another year"
        if not links:
            return "unresolved", "fixture", "No matching FIFA fixture"
        return "included", "fixture", "Matches official fixture and World Cup series or milestone"
    if suffix.startswith(str(config["year"])[2:]) or edition or re.fullmatch(r"[A-L]26", suffix):
        return "included", "tournament", "2026 tournament edition"
    return "unresolved", "tournament", "Tournament edition needs a documented decision"


def fixture_map(milestones: dict, moneyline_events: set[str], config: dict) -> tuple[dict, dict]:
    by_kickoff = defaultdict(list)
    for fixture in config["fixtures"]:
        by_kickoff[timestamp(fixture["kickoff_utc"])].append(fixture)
    aliases = config["team_code_aliases"]
    related = defaultdict(set)
    stems = {}
    for milestone in milestones.values():
        tickers = set(milestone.get("related_event_tickers", ())) | set(
            milestone.get("primary_event_tickers", ())
        )
        for ticker in tickers & moneyline_events:
            stem = event_stem(ticker)
            if not stem:
                continue
            override = config["event_overrides"].get(ticker, {}).get("fixture_id")
            candidates = []
            start = milestone.get("start_date")
            for fixture in by_kickoff[timestamp(start)] if start else ():
                home = aliases.get(fixture["home_code"], fixture["home_code"])
                away = aliases.get(fixture["away_code"], fixture["away_code"])
                if stem[-6:] in {home + away, away + home}:
                    candidates.append(fixture["fixture_id"])
            if override or len(candidates) == 1:
                fixture_id = override or candidates[0]
                if stem in stems and stems[stem] != fixture_id:
                    raise ValueError(f"Conflicting fixtures for {ticker}")
                stems[stem] = fixture_id
                for item in tickers:
                    related[item].add(fixture_id)
    return stems, related


def discover(root, api: Kalshi, config: dict, bronze: Bronze):
    # The sports filter identifies the competition. The series and event endpoints supply tickers.
    filters = api.get("/search/filters_by_sport")["filters_by_sports"]
    if config["name"] not in filters["Soccer"]["competitions"]:
        raise ValueError(f"Competition missing from Kalshi's soccer filters: {config['name']}")
    series_response = api.get("/series", {"category": "Sports", "tags": "Soccer"})["series"]
    all_series = {row["ticker"]: row for row in series_response}
    candidates = (
        {
            row["ticker"]
            for row in series_response
            if row["ticker"].startswith(tuple(config["series_prefixes"]))
            or any(
                phrase in row["title"].casefold() for phrase in ("world cup", "world soccer cup")
            )
        }
        | set(config["extra_series"])
        | {config["moneyline_series"]}
    )

    def series_events(ticker):
        return list(
            api.pages(
                "/events",
                "events",
                series_ticker=ticker,
                limit=200,
                with_milestones=str(ticker == config["moneyline_series"]).lower(),
            )
        )

    events = {}
    milestones = {}
    with ThreadPoolExecutor(5) as pool:
        for pages in pool.map(series_events, sorted(candidates)):
            for page in pages:
                events.update((row["event_ticker"], row) for row in page["events"])
                milestones.update((row["id"], row) for row in page.get("milestones", ()))
        moneyline = {
            t for t, e in events.items() if e["series_ticker"] == config["moneyline_series"]
        }
        stems, related = fixture_map(milestones, moneyline, config)

        def get_milestone_event(ticker):
            if ticker.partition("-")[0] in config["excluded_series"]:
                return None
            try:
                return api.get(f"/events/{ticker}")["event"]
            except ApiError as exc:
                if exc.status != 404:
                    raise
                return None

        missing = sorted(related.keys() - events.keys())
        for ticker, event in zip(missing, pool.map(get_milestone_event, missing), strict=True):
            events[ticker] = event or {
                "event_ticker": ticker,
                "series_ticker": ticker.partition("-")[0],
                "catalog_unavailable": True,
            }
        included_series = {e["series_ticker"] for e in events.values()} - all_series.keys()

        def get_series(ticker):
            try:
                return api.get(f"/series/{ticker}")["series"]
            except ApiError as exc:
                if exc.status != 404:
                    raise
                return None

        for row in pool.map(get_series, sorted(included_series - config["excluded_series"].keys())):
            if row:
                all_series[row["ticker"]] = row

    scope_rows = []
    link_rows = []
    events_by_series = defaultdict(set)
    for ticker, event in sorted(events.items()):
        series = event["series_ticker"]
        links = set(related[ticker])
        stem = event_stem(ticker)
        if stem in stems:
            links.add(stems[stem])
        override = config["event_overrides"].get(ticker, {})
        if "fixture_id" in override:
            links = {override["fixture_id"]}
        status, scope, reason = classify_event(event, config, links)
        if status == "included":
            events_by_series[series].add(ticker)
            if scope == "fixture":
                link_rows.extend(
                    (ticker, fixture_id, series == config["moneyline_series"])
                    for fixture_id in sorted(links)
                )
        scope_rows.append((ticker, series, status, scope, reason))

    # Both catalog feeds are required. Live-first protects the archival handoff.
    def markets_for_series(item):
        series, approved_events = item
        records = []
        for path in ("/markets", "/historical/markets"):
            for page in api.pages(path, "markets", series_ticker=series, limit=1000):
                for row in page["markets"]:
                    if (
                        row["event_ticker"] in approved_events
                        and not row.get("mve_selected_legs")
                        and not row.get("mve_collection_ticker")
                    ):
                        records.append((row, path))
        return records

    catalog_run = uuid4().hex
    market_raw = []
    events_with_markets = set()
    with ThreadPoolExecutor(5) as pool:
        for records in pool.map(markets_for_series, sorted(events_by_series.items())):
            for row, path in records:
                ticker = row["ticker"]
                events_with_markets.add(row["event_ticker"])
                market_raw.append(bronze_record(row, ticker, ticker, path, catalog_run))
    if not market_raw:
        raise ValueError(
            "Neither market catalog returned standalone contracts for this competition"
        )
    marketless = set().union(*events_by_series.values()) - events_with_markets
    for ticker in sorted(marketless):
        if ticker not in config["reviewed_gaps"]:
            scope_rows = [
                (t, s, "unresolved", sc, "Both market lists returned no standalone contracts")
                if t == ticker
                else (t, s, st, sc, why)
                for t, s, st, sc, why in scope_rows
            ]
        else:
            scope_rows = [
                (t, s, "gap", sc, config["reviewed_gaps"][ticker])
                if t == ticker
                else (t, s, st, sc, why)
                for t, s, st, sc, why in scope_rows
            ]

    bronze.write(
        {
            "fixtures": [
                bronze_record(
                    f, f["fixture_id"], f["fixture_id"], config["source_url"], catalog_run
                )
                for f in config["fixtures"]
            ],
            "series": [
                bronze_record(s, t, t, "/series", catalog_run)
                for t, s in all_series.items()
                if t in candidates or t in events_by_series
            ],
            "events": [bronze_record(e, t, t, "/events", catalog_run) for t, e in events.items()],
            "milestones": [
                bronze_record(m, k, k, "/events?with_milestones=true", catalog_run)
                for k, m in milestones.items()
            ],
            "markets": market_raw,
        }
    )
    with connect(root) as db:
        db.execute("begin")
        db.execute("delete from ops.event_scope; delete from ops.fixture_links")
        db.executemany("insert into ops.event_scope values (?, ?, ?, ?, ?)", scope_rows)
        if link_rows:
            db.executemany("insert into ops.fixture_links values (?, ?, ?)", link_rows)
        state(db, "competition", config["id"])
        state(db, "catalog_run", catalog_run)
        markets = _catalog_markets(db)
        as_of = int(time())
        for market in markets.values():
            market_history(market, as_of)
            payout = market.get("settlement_value_dollars")
            if payout is not None:
                try:
                    exact_decimal(payout, "settlement_value_dollars", precision=18, scale=4)
                except ValueError as exc:
                    raise ValueError(f"Invalid settlement for {market['ticker']}: {exc}") from exc
        db.execute("commit")
    print(
        f"Discovery: {len(events)} candidate events, {len(markets)} standalone contracts, "
        f"{len(stems)} FIFA fixtures mapped, {len(marketless)} events without contracts",
        flush=True,
    )
    return markets


def cached_markets(root) -> dict:
    with connect(root, read_only=True) as db:
        return _catalog_markets(db)


def _catalog_markets(db) -> dict:
    records = db.execute("""
        select m.ticker, m.payload
        from bronze.markets m
        join ops.event_scope e on e.event_ticker = json_extract_string(m.payload, '$.event_ticker')
        where e.status = 'included' and m.work_key = coalesce(
            (select value from ops.state where key = 'catalog_run'), '')
        qualify row_number() over (partition by m.ticker order by
            json_extract_string(m.payload, '$.updated_time')::timestamptz desc nulls last,
            captured_at desc, m.endpoint desc) = 1
    """).fetchall()
    return {key: json.loads(payload) for key, payload in records}
