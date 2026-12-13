from __future__ import annotations

import fcntl
import json
import os
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import dlt
import duckdb

from .config import PROJECT


WAREHOUSE_SETTINGS = {"threads": "4", "memory_limit": "16GB"}
GOLD_MODELS = (
    "market_outcomes",
    "market_price_hourly",
    "market_price_daily",
    "world_cup_coverage",
    "fixture_markets",
    "fetch_coverage",
    "trade_pnl",
    "loss_summary",
    "loss_by_segment",
    "loss_daily",
    "loss_size_stats",
)


def data_directory() -> Path:
    mount = Path(os.environ.get("KALSHI_VOLUME_ROOT", "/Volumes/Mac SSD")).expanduser()
    root = Path(os.environ.get("KALSHI_DATA_DIR", str(PROJECT / "data"))).expanduser().resolve()
    if not mount.is_mount() or not root.is_relative_to(mount.resolve()):
        raise RuntimeError(f"Expected a mounted data volume at {mount} containing {root}")
    root.mkdir(parents=True, exist_ok=True)
    return root


@contextmanager
def exclusive_writer(root: Path):
    with (root / "warehouse.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("Another pipeline run owns the warehouse writer lock") from exc
        yield


def connect(root: Path, *, read_only: bool = False):
    return duckdb.connect(
        str(root / "kalshi.duckdb"),
        read_only=read_only,
        config={
            **WAREHOUSE_SETTINGS,
            "temp_directory": str(root / "spill"),
            "TimeZone": "UTC",
        },
    )


def initialize(root: Path):
    with connect(root) as db:
        db.execute("""
            create schema if not exists ops;
            create table if not exists ops.fetches (
                plan varchar, work_key varchar, dataset varchar, ticker varchar, endpoint varchar,
                start_ts bigint, end_ts bigint, market_volume decimal(24, 2),
                active boolean default true, status varchar default 'pending', cursor varchar,
                attempts integer default 0, rows_loaded bigint default 0, detail varchar,
                updated_at timestamptz default current_timestamp,
                primary key (plan, work_key)
            );
            create table if not exists ops.state (key varchar primary key, value varchar);
            create table if not exists ops.consumed_cursors (
                plan varchar, work_key varchar, cursor varchar,
                primary key (plan, work_key, cursor)
            );
            create table if not exists ops.event_scope (
                event_ticker varchar primary key, series_ticker varchar, status varchar,
                scope varchar, reason varchar
            );
            create table if not exists ops.fixture_links (
                event_ticker varchar, fixture_id varchar, is_moneyline boolean,
                primary key (event_ticker, fixture_id)
            );
            create schema if not exists gold;
        """)


def state(db, key: str, value: str | None = None) -> str | None:
    if value is not None:
        db.execute("insert or replace into ops.state values (?, ?)", [key, value])
    row = db.execute("select value from ops.state where key = ?", [key]).fetchone()
    return row[0] if row else None


def bronze_record(row: dict, key: str, ticker: str, endpoint: str, work_key: str = "") -> dict:
    return {
        "entity_id": key,
        "ticker": ticker,
        "endpoint": endpoint,
        "work_key": work_key,
        "captured_at": datetime.now(UTC),
        "payload": json.dumps(row, separators=(",", ":"), ensure_ascii=False),
    }


class Bronze:
    def __init__(self, root: Path):
        os.environ.setdefault("RUNTIME__DLTHUB_TELEMETRY", "false")
        self.pipeline = dlt.pipeline(
            pipeline_name="kalshi_bronze",
            dataset_name="bronze",
            pipelines_dir=str(root / "dlt"),
            destination=dlt.destinations.duckdb(
                credentials={
                    "database": str(root / "kalshi.duckdb"),
                    "global_config": {
                        **WAREHOUSE_SETTINGS,
                        "temp_directory": str(root / "spill"),
                    },
                },
            ),
        )

    def write(self, records: dict[str, list[dict]]):
        # A dlt run with pending packages drains them and skips its new input.
        if self.pipeline.has_pending_data:
            recovered = self.pipeline.run()
            if recovered is not None:
                recovered.raise_on_failed_jobs()
            if self.pipeline.has_pending_data:
                raise RuntimeError("dlt still has pending packages after recovery")
        resources = [
            dlt.resource(rows, name=name, write_disposition="append")
            for name, rows in records.items()
            if rows
        ]
        if resources:
            self.pipeline.run(resources).raise_on_failed_jobs()


def active_slot(db) -> str | None:
    return state(db, "gold_slot")


def publish(db, slot: str):
    if slot not in {"gold_a", "gold_b"}:
        raise ValueError("Invalid Gold build schema")
    with db.cursor() as transaction:
        transaction.execute("begin")
        try:
            for model in GOLD_MODELS:
                transaction.execute(
                    f"create or replace view gold.{model} as select * from {slot}.{model}"
                )
            state(transaction, "gold_slot", slot)
            state(transaction, "gold_published_at", datetime.now(UTC).isoformat())
            transaction.execute("commit")
        except BaseException:
            transaction.execute("rollback")
            raise
