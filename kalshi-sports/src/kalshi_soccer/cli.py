from __future__ import annotations

import argparse
import os
import resource
import shutil
import sys
from collections import Counter
from contextlib import suppress
from decimal import Decimal
from pathlib import Path
from time import monotonic, time

from .api import DEFAULT_TRANSPORT, Kalshi
from .config import PROJECT, REFERENCE, competition, timestamp
from .export import export_loss_edition
from .discovery import cached_markets, discover
from .history import DEFAULT_PREFETCH_BATCHES, ingest, prepare_plan, windows_for_market
from .observability import Progress, run_dbt, show_progress
from .warehouse import (
    Bronze,
    active_slot,
    connect,
    data_directory,
    exclusive_writer,
    initialize,
    publish,
    state,
)


DBT = PROJECT / "dbt"


def publication_issues(db, expected_fixtures: int) -> list[str]:
    catalog_run = state(db, "catalog_run") or ""
    unresolved = db.execute(
        "select count(*) from ops.event_scope where status = 'unresolved'"
    ).fetchone()[0]
    reconciled = db.execute(
        """
        with matches as (
            select l.fixture_id, l.event_ticker
            from ops.fixture_links l
            join ops.event_scope e using (event_ticker)
            join (select distinct entity_id as fixture_id from bronze.fixtures where work_key = ?) f using (fixture_id)
            where l.is_moneyline and e.status = 'included'
        ), unique_fixtures as (
            select fixture_id from matches group by fixture_id having count(*) = 1
        )
        select (select count(*) from unique_fixtures),
               (select count(distinct event_ticker) from matches),
               (select count(*) from matches)
    """,
        [catalog_run],
    ).fetchone()
    plan_stats = db.execute("""
        select count(*), count(*) filter (where status not in ('complete', 'empty', 'gap'))
        from ops.fetches where active and plan = 'full'
    """).fetchone()
    missing = db.execute(
        """
        with current_markets as (
            select distinct m.ticker
            from bronze.markets m join ops.event_scope e
              on e.event_ticker = json_extract_string(m.payload, '$.event_ticker')
            where e.status = 'included' and m.work_key = ?
        ), fetch_summary as (
            select ticker, dataset, sum(rows_loaded) as rows_loaded,
                   max(market_volume) as reported_volume, bool_or(status = 'gap') as reviewed_gap
            from ops.fetches where active and plan = 'full' group by ticker, dataset
        )
        select m.ticker, d.dataset, s.reported_volume
        from current_markets m cross join (values ('trades'), ('candles')) d(dataset)
        left join fetch_summary s using (ticker, dataset)
        where s.ticker is null or (s.reported_volume > 0 and s.rows_loaded = 0 and not s.reviewed_gap)
        order by m.ticker, d.dataset limit 10
    """,
        [catalog_run],
    ).fetchall()
    issues = []
    if (state(db, "full_catalog_run") or "") != catalog_run:
        issues.append("The full backfill plan belongs to a previous catalog snapshot")
    if unresolved:
        issues.append(f"{unresolved} unresolved catalog decisions")
    if reconciled != (expected_fixtures,) * 3:
        issues.append(
            f"Expected a one-to-one mapping for all {expected_fixtures} FIFA fixtures, found {reconciled}"
        )
    if not plan_stats[0] or plan_stats[1]:
        issues.append(f"{plan_stats[1]} unresolved fetch windows out of {plan_stats[0]} planned")
    if missing:
        issues.append(
            f"Examples of missing planned history or entirely empty history despite market activity: {missing}"
        )
    return issues


def run_phase(db, phase, progress):
    state(db, "last_run_status", phase)
    if progress is not None:
        progress.write(db, phase)


def build(root: Path, mode: str, expected_fixtures: int, progress: Progress | None = None):
    with connect(root) as db:
        if mode == "full" and (issues := publication_issues(db, expected_fixtures)):
            raise RuntimeError("Gold publication blocked: " + "; ".join(issues))
        if mode == "pilot":
            slot, silver_schema = "pilot_gold", "pilot_silver"
        else:
            slot, silver_schema = ("gold_b" if active_slot(db) == "gold_a" else "gold_a"), "silver"
        run_phase(db, f"building_{mode}", progress)
    env = {
        **os.environ,
        "KALSHI_DUCKDB_PATH": str(root / "kalshi.duckdb"),
        "KALSHI_GOLD_SLOT": slot,
        "KALSHI_SILVER_SCHEMA": silver_schema,
        "KALSHI_DUCKDB_SPILL": str(root / "spill"),
        "KALSHI_REFERENCE_DIR": str(REFERENCE),
        "KALSHI_REPORT_PLAN": mode,
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_LOG_PATH": str(root / "dbt-logs"),
        "DBT_TARGET_PATH": str(root / "dbt-target"),
    }
    dbt = Path(sys.executable).with_name("dbt")
    metrics = progress.metrics.setdefault("dbt", {}) if progress is not None else {}
    run_dbt(
        [str(dbt), "build", "--project-dir", str(DBT), "--profiles-dir", str(DBT)],
        env,
        root / "spill",
        metrics,
    )
    with connect(root) as db:
        if mode == "full":
            publish(db, slot)
            print(f"Published validated Gold tables from {slot}", flush=True)
        else:
            print(f"Pilot Gold tables are queryable in {slot}", flush=True)
        run_phase(db, f"{mode}_complete", progress)


def detailed_status(root: Path):
    with connect(root, read_only=True) as db:
        for key, value in db.execute("select * from ops.state order by key").fetchall():
            print(f"{key} = {value}")
        print("Fetch windows (plan, dataset, status, windows, loaded rows)")
        for result in db.execute("""
            select plan, dataset, status, count(*), sum(rows_loaded)
            from ops.fetches where active group by all order by 1, 2, 3
        """).fetchall():
            print(*result, sep=" | ")
        print("Unresolved catalog decisions (up to 25)")
        for result in db.execute("""
            select event_ticker, reason from ops.event_scope where status = 'unresolved'
            order by event_ticker limit 25
        """).fetchall():
            print(*result, sep=" | ")


def pilot_markets(markets: dict, config: dict):
    for spec in config["pilot"]:
        ticker = spec["ticker"]
        if spec.get("first_active_contract"):
            candidates = [m for m in markets.values() if m["event_ticker"] == ticker]
            if not candidates:
                raise ValueError(f"Missing pilot event {ticker}")
            ticker = max(candidates, key=lambda m: Decimal(str(m.get("volume_fp", "0"))))["ticker"]
        yield markets[ticker], (timestamp(spec["start"]), timestamp(spec["end"]))


def main(argv: list[str] | None = None):
    parser = argparse.ArgumentParser(description="Build the local FIFA World Cup Kalshi warehouse")
    parser.add_argument("--rate", type=float, default=6, help="maximum REST requests per second")
    parser.add_argument("--transport", choices=("stdlib", "pooled"), default=DEFAULT_TRANSPORT)
    parser.add_argument(
        "--prefetch-batches", type=int, choices=(0, 1),
        help="batches to fetch ahead (default: 1 for backfill, 0 for pilot)",
    )
    parser.add_argument(
        "--details", action="store_true", help="query the idle warehouse for status"
    )
    parser.add_argument("--replay-window", metavar="WORK_KEY", help="refetch a completed window")
    parser.add_argument(
        "command", choices=("discover", "pilot", "backfill", "rebuild", "status", "export")
    )
    args = parser.parse_args(argv)
    if args.details and args.command != "status":
        parser.error("--details requires status")
    if args.replay_window is not None and args.command not in {"pilot", "backfill"}:
        parser.error("--replay-window requires pilot or backfill")
    try:
        root = data_directory()
        if args.command == "status":
            if not args.details:
                return show_progress(root)
            with exclusive_writer(root):
                detailed_status(root)
            return 0
        if args.command == "export":
            with connect(root, read_only=True) as db:
                print(export_loss_edition(db, root, competition()), flush=True)
            return 0
        with exclusive_writer(root):
            initialize(root)
            config = competition()
            started = monotonic()
            free_before = shutil.disk_usage(root).free
            progress = Progress(root)
            api = None
            try:
                with connect(root) as db:
                    run_phase(db, args.command, progress)
                if args.command == "rebuild":
                    build(root, "full", config["fixture_count"], progress)
                    return 0
                with connect(root) as db:
                    catalog_available = state(db, "competition") == config["id"]
                api = Kalshi(args.rate, args.transport)
                bronze = Bronze(root)
                if args.command == "discover" or not catalog_available:
                    markets = discover(root, api, config, bronze)
                    if args.command == "discover":
                        with connect(root) as db:
                            progress.metrics["http"] = api.metrics()
                            run_phase(db, "discovery_complete", progress)
                        return 0
                else:
                    markets = cached_markets(root)
                cutoffs = api.get("/historical/cutoff")
                as_of = int(time())
                mode = "pilot" if args.command == "pilot" else "full"
                prefetch_batches = args.prefetch_batches
                if prefetch_batches is None:
                    prefetch_batches = 1 if mode == "full" else DEFAULT_PREFETCH_BATCHES
                selected = (
                    list(pilot_markets(markets, config))
                    if mode == "pilot"
                    else [(market, None) for market in markets.values()]
                )

                def plan_at(cutoffs):
                    return [
                        window
                        for market, bounds in selected
                        for window in windows_for_market(market, cutoffs, pilot=bounds, as_of=as_of)
                    ]

                history_totals = Counter()

                def report_checkpoint(db, current):
                    progress.metrics["http"] = api.metrics()
                    progress.metrics["history"] = dict(history_totals + Counter(current))
                    progress.write(db, args.command)

                windows = plan_at(cutoffs)
                replay_window = args.replay_window
                while True:
                    if not windows:
                        raise RuntimeError("No history windows were planned")
                    print(
                        f"{mode}: {len(selected):,} contracts, {len(windows):,} planned fetch windows",
                        flush=True,
                    )
                    prepare_plan(
                        root, mode, windows, config["reviewed_gaps"],
                        replay_window=replay_window,
                    )
                    replay_window = None
                    with connect(root) as db:
                        report_checkpoint(db, {})
                    history_totals.update(
                        ingest(
                            root,
                            api,
                            mode,
                            bronze,
                            prefetch_batches=prefetch_batches,
                            on_checkpoint=report_checkpoint,
                        )
                    )
                    latest = api.get("/historical/cutoff")
                    if all(
                        latest[key] == cutoffs[key]
                        for key in ("market_settled_ts", "trades_created_ts")
                    ):
                        break
                    rerouted = plan_at(latest)
                    if rerouted == windows:
                        break
                    print(
                        "Kalshi history moved between API tiers. Reconciling changed fetch windows.",
                        flush=True,
                    )
                    windows, cutoffs = rerouted, latest
                if mode == "pilot":
                    with connect(root) as db:
                        if db.execute("""
                            select count(*) from ops.fetches
                            where plan = 'pilot' and active and status in ('pending', 'failed')
                        """).fetchone()[0]:
                            raise RuntimeError("Pilot fetches failed. See status for details.")
                progress.metrics["http"] = api.metrics()
                progress.metrics["history"] = dict(history_totals)
                print(
                    f"{mode} history metrics: {progress.metrics['history']}; HTTP: {api.metrics()}",
                    flush=True,
                )
                build(root, mode, config["fixture_count"], progress)
                seconds = monotonic() - started
                growth = (free_before - shutil.disk_usage(root).free) / (1024**2)
                peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1024**2)
                print(
                    f"{mode}: {api.requests:,} API calls in {seconds:.1f}s, "
                    f"{peak:.0f} MiB Python peak RSS, {growth:.0f} MiB net volume growth",
                    flush=True,
                )
                return 0
            except (Exception, KeyboardInterrupt):
                if api is not None:
                    progress.metrics["http"] = api.metrics()
                with suppress(Exception), connect(root) as db:
                    run_phase(db, f"{args.command}_incomplete", progress)
                raise
            finally:
                if api is not None:
                    api.close()
    except KeyboardInterrupt:
        print("Interrupted. Committed progress can be resumed.", file=sys.stderr)
        return 130
    except Exception as exc:
        print(f"{args.command} failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
