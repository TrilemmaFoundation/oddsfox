from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from .config import REFERENCE


def _utc(moment: datetime) -> str:
    """ISO-8601 UTC to the second with a Z suffix, the form the website validates."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


CENT = Decimal("0.01")
SHARE = Decimal("0.000001")
MIN_SEGMENT_TRADES = 10
MIN_DAILY_TRADES = 10
COUNT_KEYS = ("trades", "losing_trades")
SHARE_KEYS = ("losing_trade_share", "losing_contract_share", "losing_cost_share")
MEASURE_KEYS = (
    "trades", "contracts", "taker_cost", "taker_payout", "taker_pnl", "maker_pnl",
    "losing_trades", "losing_trade_share", "losing_contract_share", "losing_cost_share",
    "taker_fees_low", "taker_fees_high", "maker_fees_low", "maker_fees_high",
    "taker_pnl_after_fees_low", "taker_pnl_after_fees_high",
    "maker_pnl_after_fees_low", "maker_pnl_after_fees_high",
)
DIMENSIONS = (
    "market_class", "stage", "phase", "price_bucket", "size_bucket", "series", "match", "team",
)
PEOPLE_KEYS = ("traders", "scope", "source_title", "source_url", "published")
CONTEXT_KEYS = ("people", "notes", "fees_source", "limitations")
NOTE_KEYS = ("text", "source_title", "source_url")


def _rows(db, sql: str) -> list[dict]:
    cursor = db.execute(sql)
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def _round(value, unit: Decimal):
    if value is None:
        return None
    return float(Decimal(str(value)).quantize(unit, rounding=ROUND_HALF_UP))


def _measures(row: dict) -> dict:
    out = {}
    for key in MEASURE_KEYS:
        if key in COUNT_KEYS:
            out[key] = int(row[key])
        elif key in SHARE_KEYS:
            out[key] = _round(row[key], SHARE)
        else:
            out[key] = _round(row[key], CENT)
    return out


def _text(value, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"External context {field} must be a non-empty string")
    return value


def _external_context(config: dict) -> dict:
    path = REFERENCE / f"{config['id']}_external_context.json"
    if not path.exists():
        raise RuntimeError(f"Loss export refused: missing external context file {path}")
    context = json.loads(path.read_text())
    if not isinstance(context, dict) or set(context) != set(CONTEXT_KEYS):
        raise ValueError(f"External context must have exactly the keys {list(CONTEXT_KEYS)}")
    notes = context["notes"]
    if not isinstance(notes, list):
        raise ValueError("External context notes must be a list")
    for note in notes:
        if not isinstance(note, dict) or set(note) != set(NOTE_KEYS):
            raise ValueError(f"Each note must have exactly the keys {list(NOTE_KEYS)}: {note!r}")
        for key in NOTE_KEYS:
            _text(note[key], f"note {key}")
    source = context["fees_source"]
    if not isinstance(source, dict) or set(source) != {"url", "title"}:
        raise ValueError("External context fees_source must have exactly url and title")
    _text(source["url"], "fees_source url")
    _text(source["title"], "fees_source title")
    limitations = context["limitations"]
    if not isinstance(limitations, list):
        raise ValueError("External context limitations must be a list")
    for limitation in limitations:
        _text(limitation, "limitation")
    if context["people"] is not None:
        people = context["people"]
        if not isinstance(people, dict) or set(people) != set(PEOPLE_KEYS):
            raise ValueError(
                f"External context people must have exactly the keys {list(PEOPLE_KEYS)}"
            )
        traders = people["traders"]
        if not isinstance(traders, int) or isinstance(traders, bool) or traders <= 0:
            raise ValueError("External context people.traders must be a positive integer")
        for key in ("scope", "source_title", "source_url"):
            _text(people[key], f"people {key}")
        date.fromisoformat(people["published"])
    return context


def _size_stats(rows: list[dict]) -> dict:
    first = rows[0]
    return {
        "clusters": int(first["total_clusters"]),
        "correlations": {
            "bucket_rank": _round(first["corr_bucket_rank"], SHARE),
            "trade_size_return": _round(first["corr_size_return"], SHARE),
            "trade_size_win": _round(first["corr_size_win"], SHARE),
        },
        "rows": [
            {
                "bucket": row["bucket"], "label": row["label"], "sort": int(row["sort"]),
                "clusters": int(row["clusters"]),
                "return": _round(row["return"], SHARE),
                "std_error": _round(row["std_error"], SHARE),
                "price_mix_return": _round(row["price_mix_return"], SHARE),
                "over_clusters": int(row["over_clusters"]),
                "over_return": _round(row["over_return"], SHARE),
                "over_std_error": _round(row["over_std_error"], SHARE),
                "under_return": _round(row["under_return"], SHARE),
                "gap": _round(row["gap"], SHARE),
                "gap_std_error": _round(row["gap_std_error"], SHARE),
            }
            for row in rows
        ],
    }


def _people(context: dict, summary: dict) -> dict | None:
    people = context["people"]
    if people is None:
        return None
    average = -Decimal(str(summary["taker_pnl_after_fees_high"])) / people["traders"]
    return {
        **{key: people[key] for key in PEOPLE_KEYS},
        "avg_net_taker_loss_per_trader": _round(average, CENT),
    }


def _daily_periods(days: list[dict]) -> list[dict]:
    """Merge days with fewer than MIN_DAILY_TRADES trades forward; a short tail merges backward."""
    periods = []
    current = None
    for day in days:
        if current is None:
            current = {"period_start": day["date"], "trades": 0, "taker_cost": Decimal(0),
                       "taker_pnl": Decimal(0), "taker_fees_low": Decimal(0),
                       "taker_fees_high": Decimal(0)}
        current["date"] = day["date"]
        current["trades"] += int(day["trades"])
        for key in ("taker_cost", "taker_pnl", "taker_fees_low", "taker_fees_high"):
            current[key] += Decimal(str(day[key]))
        # Cumulative columns are running totals, so the period's last day carries them.
        for key in ("cum_taker_pnl", "cum_taker_fees_low", "cum_taker_fees_high"):
            current[key] = Decimal(str(day[key]))
        if current["trades"] >= MIN_DAILY_TRADES:
            periods.append(current)
            current = None
    if current is not None:
        if periods:
            tail = periods[-1]
            tail["date"] = current["date"]
            tail["trades"] += current["trades"]
            for key in ("taker_cost", "taker_pnl", "taker_fees_low", "taker_fees_high"):
                tail[key] += current[key]
            for key in ("cum_taker_pnl", "cum_taker_fees_low", "cum_taker_fees_high"):
                tail[key] = current[key]
        else:
            periods.append(current)
    return periods


def _guard(summary: dict, failed_windows: int, segments: list[dict], daily: list[dict]):
    if not summary["trades"]:
        raise RuntimeError("Loss export refused: there are no trades in gold.trade_pnl")
    problems = []
    if summary["unfinalized_markets"]:
        problems.append(f"{summary['unfinalized_markets']} markets in scope are not finalized")
    if summary["null_settlement_markets"]:
        problems.append(f"{summary['null_settlement_markets']} markets lack a settlement value")
    if failed_windows:
        problems.append(f"{failed_windows} fetch windows failed")
    coverage = summary["coverage_ratio"]
    if coverage is None or Decimal(str(coverage)) < Decimal("0.999"):
        problems.append(f"coverage ratio {coverage} is below 0.999")
    small = [
        f"{row['dimension']} {row['bucket']} ({row['trades']} trades)"
        for row in segments if row["trades"] < MIN_SEGMENT_TRADES
    ]
    if small:
        problems.append(
            f"{len(small)} segment rows have fewer than {MIN_SEGMENT_TRADES} trades: "
            + ", ".join(small[:20])
        )
    short_days = [
        f"{row['period_start']} to {row['date']} ({row['trades']} trades)"
        for row in daily if row["trades"] < MIN_DAILY_TRADES
    ]
    if short_days:
        problems.append(
            f"{len(short_days)} daily rows have fewer than {MIN_DAILY_TRADES} trades: "
            + ", ".join(short_days[:20])
        )
    if problems:
        raise RuntimeError("Loss export refused: " + "; ".join(problems))


def _stage(path: Path, data: bytes) -> Path:
    fd, temp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    with os.fdopen(fd, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    return Path(temp)


def _publish(files: list[tuple[Path, bytes]]):
    staged = []
    try:
        for path, data in files:
            staged.append((_stage(path, data), path))
    except BaseException:
        for temp, _ in staged:
            temp.unlink(missing_ok=True)
        raise
    for temp, path in staged:
        os.replace(temp, path)


def export_loss_edition(db, root: Path, config: dict, now: datetime | None = None) -> Path:
    now = now or datetime.now(UTC)
    context = _external_context(config)
    summary = _rows(db, "select * from gold.loss_summary")[0]
    failed_windows = db.execute(
        "select count(*) from gold.fetch_coverage where status = 'failed'"
    ).fetchone()[0]
    segment_rows = _rows(db, "select * from gold.loss_by_segment order by dimension, sort")
    size_rows = _rows(db, "select * from gold.loss_size_stats order by sort")
    daily_days = _rows(db, "select * from gold.loss_daily order by date")
    daily = [
        {
            "period_start": row["period_start"].isoformat(),
            "date": row["date"].isoformat(),
            "trades": int(row["trades"]),
            "taker_cost": _round(row["taker_cost"], CENT),
            "taker_pnl": _round(row["taker_pnl"], CENT),
            "taker_fees_low": _round(row["taker_fees_low"], CENT),
            "taker_fees_high": _round(row["taker_fees_high"], CENT),
            "cum_taker_pnl": _round(row["cum_taker_pnl"], CENT),
            "cum_taker_fees_low": _round(row["cum_taker_fees_low"], CENT),
            "cum_taker_fees_high": _round(row["cum_taker_fees_high"], CENT),
        }
        for row in _daily_periods(daily_days)
    ]
    _guard(summary, failed_windows, segment_rows, daily)
    sizes = sum(1 for row in segment_rows if row["dimension"] == "size_bucket")
    if len(size_rows) != sizes:
        raise RuntimeError(
            f"Loss export refused: gold.loss_size_stats has {len(size_rows)} rows "
            f"for {sizes} size buckets"
        )

    changes = json.loads((REFERENCE / "kalshi_fee_changes.json").read_text())
    segments = {dimension: [] for dimension in DIMENSIONS}
    for row in segment_rows:
        segments[row["dimension"]].append({
            "bucket": row["bucket"], "label": row["label"], "sort": int(row["sort"]),
            **_measures(row),
        })
    edition_id = f"{config['id']}-{now:%Y-%m-%d}"
    edition = {
        "schema_version": 1,
        "edition_id": edition_id,
        "generated_at": _utc(now),
        "competition": {"id": config["id"], "name": config["name"], "year": config["year"]},
        "data": {
            "source": "Kalshi public historical API: trades, markets and settlements",
            "first_trade_at": _utc(summary["first_trade_at"]),
            "last_trade_at": _utc(summary["last_trade_at"]),
            "markets": int(summary["markets"]),
            "trades": int(summary["trades"]),
            "contracts": _round(summary["contracts"], CENT),
            "reported_contracts": _round(summary["reported_contracts"], CENT),
            "coverage_ratio": _round(summary["coverage_ratio"], SHARE),
        },
        "fees": {
            "taker_rate": float(summary["taker_fee_rate"]),
            "maker_rate": float(summary["maker_fee_rate"]),
            "maker_fee_series": int(summary["maker_fee_series"]),
            "fee_series": int(summary["fee_series"]),
            "source_url": context["fees_source"]["url"],
            "source_title": context["fees_source"]["title"],
            "fee_changes_source_url": changes["source_url"],
        },
        "summary": _measures(summary),
        "segments": segments,
        "size_stats": _size_stats(size_rows),
        "daily": daily,
        "external_context": {
            "people": _people(context, summary),
            "notes": context["notes"],
        },
        "limitations": context["limitations"],
    }

    out = root / "exports" / config["id"]
    out.mkdir(parents=True, exist_ok=True)
    text = json.dumps(edition, sort_keys=True, indent=2, ensure_ascii=False) + "\n"
    body = text.encode("utf-8")
    digest = hashlib.sha256(body).hexdigest() + "\n"
    path = out / f"{edition_id}.json"
    _publish([(path, body), (out / f"{edition_id}.sha256", digest.encode("ascii"))])
    return path
