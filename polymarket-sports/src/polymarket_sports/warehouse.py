"""DuckDB warehouse: raw tables from the local catalogue, scope, fee periods and taker files, then dbt.

Raw tables live in schema `raw` and are rebuilt on every build. dbt builds `silver` and `gold` from
them. The warehouse holds wallet addresses; it stays under data/, which git ignores.
"""

from __future__ import annotations

import csv
import json
import os
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

import duckdb

from .discovery import ROOT
from .fees import load_periods

DATA = ROOT / "data"
DBT = ROOT / "dbt"
DB_NAME = "polymarket.duckdb"
BUILD_MARKER = "build.json"  # written last by build_warehouse; export checks it
MIN_FREE_BYTES = 20 * 2**30  # DuckDB spills the 19M-row trade tables to disk on a laptop
TRADE_COLUMNS = (
    "{'transaction_hash': 'VARCHAR', 'proxy_wallet': 'VARCHAR', 'token_id': 'VARCHAR', "
    "'condition_id': 'VARCHAR', 'side': 'VARCHAR', 'size': 'DECIMAL(24,12)', "
    "'price': 'DECIMAL(18,12)', 'timestamp': 'BIGINT', 'outcome_index': 'INTEGER'}"
)


def data_directory() -> Path:
    """The data root, with room to build. If POLYMARKET_VOLUME_ROOT is set, that volume must be
    mounted and contain the root (set it to keep data on a separate SSD)."""
    root = Path(os.environ.get("POLYMARKET_DATA_DIR", str(DATA))).expanduser().resolve()
    if "POLYMARKET_VOLUME_ROOT" in os.environ:
        mount = Path(os.environ["POLYMARKET_VOLUME_ROOT"]).expanduser()
        if not mount.is_mount() or not root.is_relative_to(mount.resolve()):
            raise RuntimeError(f"Expected a mounted data volume at {mount} containing {root}")
    root.mkdir(parents=True, exist_ok=True)
    free = shutil.disk_usage(root).free
    if free < MIN_FREE_BYTES:
        raise RuntimeError(f"{free / 2**30:.1f} GiB free under {root}; need 20 GiB")
    return root


def connect(root: Path, *, read_only: bool = False):
    return duckdb.connect(
        str(root / DB_NAME),
        read_only=read_only,
        config={
            "threads": "4",
            "memory_limit": "16GB",
            "temp_directory": str(root / "spill"),
            "TimeZone": "UTC",
        },
    )


def competition(manifest: Path) -> dict:
    """The manifest, with its fixtures read in place from the Kalshi reference CSV."""
    config = json.loads(manifest.read_text())
    with (ROOT / config["fixtures_csv"]).open(newline="") as records:
        fixtures = list(csv.DictReader(records))
    expected = set(range(1, len(fixtures) + 1))
    if (
        len({row["fixture_id"] for row in fixtures if row["fixture_id"]}) != len(expected)
        or {int(row["match_number"]) for row in fixtures} != expected
    ):
        raise ValueError(
            "Invalid fixture reference: match IDs and numbers must be unique and complete"
        )
    config["fixtures"] = fixtures
    return config


def _sql_list(paths: list[Path]) -> str:
    return "[" + ", ".join("'" + str(p).replace("'", "''") + "'" for p in paths) + "]"


def load_raw(db, *, catalog: Path, scope: Path, trades: Path, periods: Path, manifest: Path):
    """Write schema raw from the local files. A .failed trade file loads unless its condition has a
    final file; silver decides what each one means (see markets.sql)."""
    config = competition(manifest)
    db.execute("drop schema if exists raw cascade")
    db.execute("create schema raw")
    db.execute("create table raw.scope as select * from read_csv(?)", [str(scope)])
    included = {
        r[0]
        for r in db.execute("select event_slug from raw.scope where status = 'included'").fetchall()
    }
    aliases = config["team_code_aliases"]
    events = json.loads(catalog.read_text())
    db.execute("create table raw.gamma_events (slug varchar, title varchar)")
    db.execute(
        "create table raw.gamma_markets (condition_id varchar, event_slug varchar, "
        "market_slug varchar, fee_type varchar, sports_market_type varchar, "
        "uma_status varchar, reported_volume varchar, team_code varchar, neg_risk boolean, "
        "created_at varchar)"
    )
    db.execute(
        "create table raw.gamma_tokens (condition_id varchar, token_id varchar, "
        "outcome_index integer, outcome_price varchar)"
    )
    event_rows, market_rows, token_rows = [], [], []
    for event in events:
        if event["slug"] not in included:
            continue
        event_rows.append((event["slug"], event.get("title")))
        for m in event.get("markets") or []:
            cid = m["conditionId"].lower()
            token_ids = [str(t) for t in json.loads(m.get("clobTokenIds") or "[]")]
            prices = json.loads(m.get("outcomePrices") or "[]")
            if len(token_ids) != len(prices):
                raise ValueError(f"{m['slug']}: {len(token_ids)} tokens but {len(prices)} prices")
            kind = m.get("sportsMarketType")
            suffix = m["slug"].rsplit("-", 1)[-1].upper()
            # A moneyline slug ends in the team's Gamma abbreviation, or DRAW for the tie market.
            team = None if kind != "moneyline" or suffix == "DRAW" else aliases.get(suffix, suffix)
            market_rows.append(
                (
                    cid,
                    event["slug"],
                    m["slug"],
                    m.get("feeType"),
                    kind,
                    m.get("umaResolutionStatus"),
                    None if m.get("volume") is None else str(m["volume"]),  # None: no volume key
                    team,
                    m.get("negRisk"),
                    m.get("createdAt"),
                )
            )
            token_rows += [(cid, t, i, str(p)) for i, (t, p) in enumerate(zip(token_ids, prices))]
    db.executemany("insert into raw.gamma_events values (?, ?)", event_rows)
    db.executemany(
        "insert into raw.gamma_markets values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", market_rows
    )
    db.executemany("insert into raw.gamma_tokens values (?, ?, ?, ?)", token_rows)

    db.execute(
        "create table raw.fixtures (fixture_id varchar, match_number integer, "
        "kickoff_utc varchar, stage varchar, home_code varchar, away_code varchar, "
        "home_team varchar, away_team varchar)"
    )
    db.executemany(
        "insert into raw.fixtures values (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                f["fixture_id"],
                int(f["match_number"]),
                f["kickoff_utc"],
                f["stage"],
                f["home_code"],
                f["away_code"],
                f["home_team"],
                f["away_team"],
            )
            for f in config["fixtures"]
        ],
    )

    db.execute(
        "create table raw.fee_periods (fee_type varchar, exchange varchar, rate varchar, "
        "exponent varchar, effective_at varchar, effective_by varchar, effective_until varchar, "
        "neg_risk varchar, side varchar, market_created_from varchar, "
        "market_created_before varchar, base varchar, fee_in_shares varchar)"
    )
    db.executemany(
        "insert into raw.fee_periods values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                fee_type,
                p["exchange"],
                str(p["rate"]),
                str(p["exponent"]),
                p["effective_at"],
                p["effective_by"],
                p.get("effective_until"),
                None if p.get("neg_risk") is None else str(p["neg_risk"]).lower(),
                p.get("side"),
                p.get("market_created_from"),
                p.get("market_created_before"),
                p.get("base"),
                str(p.get("fee_in_shares", False)).lower(),
            )
            for fee_type, entries in load_periods(periods)["fee_types"].items()
            for p in entries
        ],
    )

    names = sorted(p.name for p in trades.glob("*.ndjson.gz"))
    # Failed files load too, unless a refetch left a final file for the same condition: one per market.
    kept = [n for n in names if not (".failed." in n and n.replace(".failed", "") in names)]
    db.execute("create table raw.trade_files (condition_id varchar, status varchar)")
    db.executemany(
        "insert into raw.trade_files values (?, ?)",
        [(n.split(".")[0].lower(), "failed" if ".failed." in n else "final") for n in kept],
    )
    files = [trades / n for n in kept]
    if files:
        db.execute(
            f"create table raw.trades as select * from read_json({_sql_list(files)}, "
            f"format='newline_delimited', columns={TRADE_COLUMNS}, filename=false)"
        )
    else:
        db.execute(
            "create table raw.trades (transaction_hash varchar, proxy_wallet varchar, "
            "token_id varchar, condition_id varchar, side varchar, size decimal(24,12), "
            "price decimal(18,12), timestamp bigint, outcome_index integer)"
        )


def build_warehouse(
    root: Path, *, catalog: Path, scope: Path, trades: Path, periods: Path, manifest: Path
) -> None:
    """Load raw tables, then run dbt build (models and tests). A failed test raises.

    The marker is removed first and written last, with the build id and raw row count, so an
    interrupted build leaves no marker and export refuses it.
    """
    marker = root / BUILD_MARKER
    marker.unlink(missing_ok=True)
    (root / "dbt-target" / "run_results.json").unlink(missing_ok=True)
    build_id = uuid.uuid4().hex
    with connect(root) as db:
        load_raw(
            db, catalog=catalog, scope=scope, trades=trades, periods=periods, manifest=manifest
        )
        trade_rows = db.execute("select count(*) from raw.trades").fetchone()[0]
        db.execute("create table raw.build (build_id varchar, trade_rows bigint)")
        db.execute("insert into raw.build values (?, ?)", [build_id, trade_rows])
    env = {
        **os.environ,
        "POLYMARKET_DUCKDB_PATH": str(root / DB_NAME),
        "POLYMARKET_DUCKDB_SPILL": str(root / "spill"),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_LOG_PATH": str(root / "dbt-logs"),
        "DBT_TARGET_PATH": str(root / "dbt-target"),
    }
    dbt = Path(sys.executable).with_name("dbt")
    subprocess.run(
        [str(dbt), "build", "--project-dir", str(DBT), "--profiles-dir", str(DBT)],
        env=env,
        check=True,
    )
    tmp = marker.with_name(marker.name + ".tmp")
    tmp.write_text(json.dumps({"build_id": build_id, "trade_rows": trade_rows}))
    os.replace(tmp, marker)
