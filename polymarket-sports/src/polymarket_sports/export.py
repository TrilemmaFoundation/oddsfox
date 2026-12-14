"""The Polymarket loss edition: aggregates of gold, written with the guards that refuse a bad edition.

The contract is docs/loss-edition-v1.md in kalshi-sports, plus the Polymarket additions. Fees carry
both bounds as Kalshi does; inside a fee-change window they differ.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from .discovery import ROOT
from .warehouse import BUILD_MARKER

REFERENCE = ROOT / "data_reference"
ADDRESS = re.compile(r"0x[0-9a-fA-F]{40}")  # also matches a 0x + 64-hex transaction hash
SOURCE = (
    "Polymarket Data API taker trades (taker_only), Gamma market catalogue and settlements, "
    "and Polygon receipts for fee periods"
)
BASIS = (
    "Taker trades only, each held to settlement and counted after platform fees. "
    "Wallets are not people: one person can use several wallets."
)
REASONS = {  # each completes "Not valued: ..." (market reasons print markets, trade reasons trades)
    "unresolved": "whose settlement is not final (UMA status not resolved)",
    "no_fee_period": "whose fee type has no measured fee period",
    "no_token_match": "whose outcome token is not one of its market's tokens",
    "before_first_fee_period": "before the first measured fee period of their fee type",
}
TRADE_REASONS = ("no_token_match", "before_first_fee_period")
TRADE_COUNT = re.compile(r"(\d[\d,]*) trades\b")


def _utc(moment: datetime) -> str:
    """ISO-8601 UTC to the second with a Z suffix, the form the website validates."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


CENT = Decimal("0.01")
SHARE = Decimal("0.000001")
MIN_SEGMENT_TRADES = 10
MIN_DAILY_TRADES = 10
MIN_COVERAGE = Decimal("0.999")
MAX_MISMATCH_GAP = Decimal("0.001")  # absolute feed-minus-reported gap over reported volume
COUNT_KEYS = ("trades", "losing_trades")
SHARE_KEYS = ("losing_trade_share", "losing_contract_share", "losing_cost_share")
MEASURE_KEYS = (
    "trades",
    "contracts",
    "taker_cost",
    "taker_payout",
    "taker_pnl",
    "maker_pnl",
    "losing_trades",
    "losing_trade_share",
    "losing_contract_share",
    "losing_cost_share",
    "taker_fees_low",
    "taker_fees_high",
    "maker_fees_low",
    "maker_fees_high",
    "taker_pnl_after_fees_low",
    "taker_pnl_after_fees_high",
    "maker_pnl_after_fees_low",
    "maker_pnl_after_fees_high",
)
DIMENSIONS = (
    "market_class",
    "stage",
    "phase",
    "price_bucket",
    "size_bucket",
    "series",
    "match",
    "team",
)
CONTEXT_KEYS = ("people", "notes", "fees_source", "limitations")
FEE_SAMPLE = REFERENCE / "polymarket_fee_sample.json"  # builder share, read from the sample file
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
    if context["people"] is not None:
        raise ValueError("External context people must be null: traders are counted in traders")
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
                "bucket": row["bucket"],
                "label": row["label"],
                "sort": int(row["sort"]),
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


def _daily_periods(days: list[dict]) -> list[dict]:
    """Merge days with fewer than MIN_DAILY_TRADES trades forward; a short tail merges backward."""
    periods = []
    current = None
    for day in days:
        if current is None:
            current = {
                "period_start": day["date"],
                "trades": 0,
                "taker_cost": Decimal(0),
                "taker_pnl": Decimal(0),
                "taker_fees_low": Decimal(0),
                "taker_fees_high": Decimal(0),
            }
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


def _guard(summary: dict, scope_gaps: int, segments: list[dict], daily: list[dict]):
    if not summary["trades"]:
        raise RuntimeError("Loss export refused: there are no valued trades in gold.trade_pnl")
    problems = []
    if scope_gaps:
        problems.append(f"{scope_gaps} scope rows have status gap")
    coverage = summary["coverage_ratio"]
    if coverage is None or Decimal(str(coverage)) < MIN_COVERAGE:
        problems.append(f"coverage ratio {coverage} is below {MIN_COVERAGE}")
    gap = summary["mismatch_gap_ratio"]
    if Decimal(str(gap)) > MAX_MISMATCH_GAP:
        problems.append(f"volume mismatch gap ratio {gap} is above {MAX_MISMATCH_GAP}")
    small = [
        f"{row['dimension']} {row['bucket']} ({row['trades']} trades)"
        for row in segments
        if row["trades"] < MIN_SEGMENT_TRADES
    ]
    if small:
        problems.append(
            f"{len(small)} segment rows have fewer than {MIN_SEGMENT_TRADES} trades: "
            + ", ".join(small[:20])
        )
    short_days = [
        f"{row['period_start']} to {row['date']} ({row['trades']} trades)"
        for row in daily
        if row["trades"] < MIN_DAILY_TRADES
    ]
    if short_days:
        problems.append(
            f"{len(short_days)} daily rows have fewer than {MIN_DAILY_TRADES} trades: "
            + ", ".join(short_days[:20])
        )
    if problems:
        raise RuntimeError("Loss export refused: " + "; ".join(problems))


def _tests_passed(root: Path) -> None:
    """Refuses unless the last dbt build ran tests and none failed."""
    path = root / "dbt-target" / "run_results.json"
    if not path.exists():
        raise RuntimeError("Loss export refused: no dbt run results; run build first")
    results = json.loads(path.read_text())["results"]
    failed = [r["unique_id"] for r in results if r["status"] in ("fail", "error", "runtime error")]
    if failed:
        raise RuntimeError(f"Loss export refused: failing dbt tests: {', '.join(failed[:10])}")
    if not any(r["unique_id"].startswith("test.") for r in results):
        raise RuntimeError("Loss export refused: the last dbt build ran no tests")


def _trades(n: int) -> str:
    """A trade count for a note. Counts under 10 are not printed."""
    return "fewer than 10 trades" if n < MIN_SEGMENT_TRADES else f"{n:,} trades"


def _exclusion_notes(exclusions: list[dict]) -> list[str]:
    notes = []
    shown = [r for r in exclusions if r["markets"] or r["trades"]]
    for row in sorted(shown, key=lambda r: list(REASONS).index(r["reason"])):
        contracts = _round(row["contracts"], CENT)
        if row["reason"] in TRADE_REASONS:
            notes.append(
                f"Not valued: {_trades(int(row['trades']))} ({contracts:,.2f} contracts) in "
                f"{int(row['markets']):,} markets, {REASONS[row['reason']]}."
            )
        else:
            notes.append(
                f"Not valued: {int(row['markets']):,} markets ({contracts:,.2f} reported "
                f"contracts; {_trades(int(row['trades']))}), {REASONS[row['reason']]}."
            )
    return notes


def _small_trade_counts(texts: list[str]):
    """Refuses an edition whose notes print a trade count under 10, whatever text produced it."""
    for text in texts:
        for found in TRADE_COUNT.findall(text):
            if int(found.replace(",", "")) < MIN_SEGMENT_TRADES:
                raise RuntimeError(
                    f"Loss export refused: a note prints {found} trades, under {MIN_SEGMENT_TRADES}"
                )


def _series_note(summary: dict, segment_rows: list[dict]) -> list[str]:
    """Said when folded series under 10 trades were dropped from the series breakdown."""
    shown = sum(int(r["trades"]) for r in segment_rows if r["dimension"] == "series")
    omitted = int(summary["trades"]) - shown
    if not omitted:
        return []
    return [
        "Series with fewer than 10 trades are left out of the series breakdown: "
        f"{_trades(omitted)} in total."
    ]


def _built_from_warehouse(db, root: Path):
    """Refuses unless the warehouse is the one the last complete build wrote (see build_warehouse)."""
    path = root / BUILD_MARKER
    if not path.exists():
        raise RuntimeError("Loss export refused: no build marker; run build first")
    marker = json.loads(path.read_text())
    recorded = db.execute(
        "select count(*) from information_schema.tables "
        "where table_schema = 'raw' and table_name = 'build'"
    ).fetchone()[0]
    if not recorded:
        raise RuntimeError("Loss export refused: the warehouse has no build record; run build")
    build_id, trade_rows = db.execute("select build_id, trade_rows from raw.build").fetchone()
    current = db.execute("select count(*) from raw.trades").fetchone()[0]
    if marker != {"build_id": build_id, "trade_rows": trade_rows} or trade_rows != current:
        raise RuntimeError(
            "Loss export refused: the build marker is stale; the warehouse changed after its last "
            "complete build. Run build again"
        )


def _cohort_note(db) -> list[str]:
    """The neg-risk cohort whose V1 fee is a formula (netted BUY, min-base SELL), from the warehouse."""
    row = _rows(
        db,
        """
        select count(distinct t.condition_id) as markets, count(*) as trades,
               sum(t.taker_fee_low) as fee_low, sum(t.taker_fee_high) as fee_high
        from gold.trade_pnl t
        where exists (
            select 1 from gold.trade_fee_candidates c
            join silver.fee_periods p using (period_id)
            where c.trade_id = t.trade_id and p.exchange = 'V1' and p.neg_risk and p.rate > 0
        )
        """,
    )[0]
    if not row["trades"]:
        return []
    return [
        f"Neg-risk markets created from 2026-04-06 with a V1 fee-bearing period as a candidate: "
        f"{int(row['markets']):,} markets and {_trades(int(row['trades']))}, with fees of "
        f"${_round(row['fee_low'], CENT):,.2f} at the low bound and "
        f"${_round(row['fee_high'], CENT):,.2f} at the high bound. This cohort's fee rests on the "
        "formula, verified on a receipt sample, not on a per-trade on-chain check."
    ]


def _unmatched_note(db) -> list[str]:
    """Valued trades of markets whose feed did not match Gamma's volume, or with no volume at all."""
    row = _rows(
        db,
        """
        select count(*) as trades, coalesce(sum(t.contracts), 0) as contracts,
               (select count(*) from gold.trade_pnl) as all_trades,
               (select sum(contracts) from gold.trade_pnl) as all_contracts
        from gold.trade_pnl t
        join silver.markets m using (condition_id)
        where m.download_status in ('volume_mismatch', 'no_reported_volume')
        """,
    )[0]
    return [
        f"Markets whose trade feed did not match Gamma's reported volume, or that Gamma gives no "
        f"volume for, account for {_trades(int(row['trades']))} that are valued "
        f"({_round(row['contracts'], CENT):,.2f} contracts; "
        f"{int(row['trades']) / int(row['all_trades']):.2%} of valued trades and "
        f"{_round(Decimal(str(row['contracts'])) / Decimal(str(row['all_contracts'])), SHARE):.2%}"
        " of valued contracts). Their trades were verified against the blockchain by sampling, and "
        "every sampled trade matched. They are not part of the fee receipt sample."
    ]


def _reference_notes(summary: dict) -> list[str]:
    """Markets whose feed disagrees with Gamma's volume, and markets Gamma gives no volume."""
    return [
        f"Volume mismatch: {int(summary['mismatch_markets']):,} markets have a trade feed more than "
        "0.01% away from Gamma's reported volume. Their trades are valued from the feed. Against "
        f"reported volume the feed is {_round(summary['mismatch_abs_gap'], CENT):,.2f} contracts "
        f"out in absolute terms and {_round(summary['mismatch_net_gap'], CENT):,.2f} net.",
        f"No reported volume: {int(summary['no_reference_markets']):,} markets have no volume in "
        "Gamma. Their trades are valued and included in the totals, but not in coverage_ratio: "
        f"{_trades(int(summary['no_reference_trades']))} "
        f"({_round(summary['no_reference_contracts'], CENT):,.2f} contracts).",
    ]


def _period_note(p: dict) -> str:
    """One measured period in words: exchange, rate, base, side, cohort and start window."""
    parts = [f"{p['fee_type']} on {p['exchange']}, rate {float(p['rate']):g}"]
    if float(p["exponent"]) != 1:
        parts.append(f"exponent {float(p['exponent']):g}")
    if p["base"] != "p(1-p)":
        parts.append(f"fee on {p['base']}")
    if p["fee_in_shares"]:
        parts.append("BUY fee withheld from shares (netted size)")
    if p["side"]:
        parts.append(f"{p['side']} only")
    if p["neg_risk"] is not None:
        parts.append("neg-risk markets" if p["neg_risk"] else "non-neg-risk markets")
    if p["market_created_from"] or p["market_created_before"]:
        parts.append(
            "markets created "
            + (f"from {_utc(p['market_created_from'])}" if p["market_created_from"] else "")
            + (" " if p["market_created_from"] and p["market_created_before"] else "")
            + (f"before {_utc(p['market_created_before'])}" if p["market_created_before"] else "")
        )
    start = f"starts between {_utc(p['effective_at'])} and {_utc(p['effective_by'])}"
    if p["effective_at"] == p["effective_by"]:
        start = f"starts at {_utc(p['effective_at'])}"
    parts.append(start)
    if p["effective_until"]:
        parts.append(f"ends at {_utc(p['effective_until'])}")
    return ", ".join(parts) + f"; {p['markets']:,} markets."


def _schedule_notes(used: list[dict], causes: list[dict]) -> list[str]:
    """What the fee bounds are made of: each period used, and the dollars of the range by cause."""
    notes = [
        "Measured fee periods used by valued trades: " + " ".join(_period_note(p) for p in used)
    ]
    labels = {
        "cutover": "the V1 to V2 cutover (a V1 cohort and V2 0.03 both possible, 2026-04-07 to 2026-05-28)",
        "july_window": "the 0.03 to 0.05 change (2026-07-10 02:30 to 03:30 UTC, per market)",
        "v1_cohort": "other V1 cohorts",
    }
    total = sum(Decimal(str(c["range"])) for c in causes)
    parts = [
        f"{labels[c['cause']]} ${_round(c['range'], CENT):,.2f}"
        for c in causes
        if c["cause"] in labels and Decimal(str(c["range"])) > 0
    ]
    if total:
        notes.append(
            f"The fee range (high minus low) is ${_round(total, CENT):,.2f}: "
            + "; ".join(parts)
            + ". Each trade's bounds are the least and greatest candidate fee; a trade with no range "
            "has one candidate or equal candidate fees."
        )
    return notes


def _publish_files(files: list[tuple[Path, bytes]]):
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


def _stage(path: Path, data: bytes) -> Path:
    fd, temp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    with os.fdopen(fd, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.chmod(temp, 0o644)  # mkstemp creates 0600; the edition is ordinary published data
    return Path(temp)


def export_edition(db, root: Path, config: dict, now: datetime | None = None) -> Path:
    now = now or datetime.now(UTC)
    context = _external_context(config)
    _tests_passed(root)
    _built_from_warehouse(db, root)
    missing = db.execute(
        "select count(*) from silver.markets where download_status = 'none' and reported_volume > 0"
    ).fetchone()[0]
    if missing:
        raise RuntimeError(
            f"Loss export refused: {missing} included markets have a reported volume but no trade file"
        )
    summary = _rows(db, "select * from gold.loss_summary")[0]
    scope_gaps = db.execute("select count(*) from raw.scope where status = 'gap'").fetchone()[0]
    exclusions = _rows(db, "select * from gold.valuation_exclusions")
    segment_rows = _rows(db, "select * from gold.loss_by_segment order by dimension, sort")
    size_rows = _rows(db, "select * from gold.loss_size_stats order by sort")
    daily_days = _rows(db, "select * from gold.loss_daily order by date")
    traders = _rows(db, "select * from gold.loss_traders")[0]
    # Periods that were a candidate for a valued trade. Rows with one fee type, rate and exponent
    # merge (distinct markets), so each schedule row is unique.
    used = _rows(
        db,
        """
        select p.*, count(distinct t.condition_id) as markets
        from gold.trade_fee_candidates c
        join gold.trade_pnl t using (trade_id)
        join silver.fee_periods p using (period_id)
        group by all
        order by p.fee_type, p.effective_at, p.period_id
    """,
    )
    schedules = _rows(
        db,
        """
        select p.fee_type, p.rate, p.exponent, count(distinct t.condition_id) as markets
        from gold.trade_fee_candidates c
        join gold.trade_pnl t using (trade_id)
        join silver.fee_periods p using (period_id)
        group by p.fee_type, p.rate, p.exponent
        order by p.fee_type, p.rate, p.exponent
    """,
    )
    causes = _rows(
        db,
        """
        select fee_range_cause as cause, sum(taker_fee_high - taker_fee_low) as range
        from gold.trade_pnl group by 1
    """,
    )
    sample = json.loads(FEE_SAMPLE.read_text())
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
    _guard(summary, scope_gaps, segment_rows, daily)
    sizes = sum(1 for row in segment_rows if row["dimension"] == "size_bucket")
    if len(size_rows) != sizes:
        raise RuntimeError(
            f"Loss export refused: gold.loss_size_stats has {len(size_rows)} rows "
            f"for {sizes} size buckets"
        )
    if not traders["taker_wallets"]:
        raise RuntimeError("Loss export refused: no taker wallets")

    segments = {dimension: [] for dimension in DIMENSIONS}
    for row in segment_rows:
        segments[row["dimension"]].append(
            {
                "bucket": row["bucket"],
                "label": row["label"],
                "sort": int(row["sort"]),
                **_measures(row),
            }
        )
    edition_id = f"{config['id']}-{now:%Y-%m-%d}"
    edition = {
        "schema_version": 1,
        "venue": "polymarket",
        "edition_id": edition_id,
        "generated_at": _utc(now),
        "competition": {"id": config["id"], "name": config["name"], "year": config["year"]},
        "data": {
            "source": SOURCE,
            "first_trade_at": _utc(summary["first_trade_at"]),
            "last_trade_at": _utc(summary["last_trade_at"]),
            "markets": int(summary["markets"]),
            "trades": int(summary["trades"]),
            "contracts": _round(summary["contracts"], CENT),
            "reported_contracts": _round(summary["reported_contracts"], CENT),
            "coverage_ratio": _round(summary["coverage_ratio"], SHARE),
        },
        "fees": {
            "model": "polymarket",
            "schedules": [
                {
                    "fee_type": row["fee_type"],
                    "rate": float(row["rate"]),
                    "exponent": float(row["exponent"]),
                    "markets": int(row["markets"]),
                }
                for row in schedules
            ],
            "builder_fee_share": {
                "estimate": _round(sample["builder_fee_share"], SHARE),
                "sample_trades": sample["sample_transactions"],
            },
            "source_url": context["fees_source"]["url"],
            "source_title": context["fees_source"]["title"],
        },
        "traders": {
            "taker_wallets": int(traders["taker_wallets"]),
            "losing_taker_wallets": int(traders["losing_taker_wallets"]),
            "losing_share": _round(
                Decimal(int(traders["losing_taker_wallets"])) / int(traders["taker_wallets"]),
                SHARE,
            ),
            "basis": BASIS,
        },
        "summary": _measures(summary),
        "segments": segments,
        "size_stats": _size_stats(size_rows),
        "daily": daily,
        "external_context": {"people": None, "notes": context["notes"]},
        "limitations": [
            *context["limitations"],
            *_exclusion_notes(exclusions),
            *_reference_notes(summary),
            *_unmatched_note(db),
            *_cohort_note(db),
            *_series_note(summary, segment_rows),
            *_schedule_notes(used, causes),
        ],
    }
    _small_trade_counts(edition["limitations"])

    out = root / "editions" / config["id"]
    out.mkdir(parents=True, exist_ok=True)
    text = json.dumps(edition, sort_keys=True, indent=2, ensure_ascii=False) + "\n"
    if ADDRESS.search(text):
        raise RuntimeError(
            "Loss export refused: a wallet address or transaction hash is in the edition"
        )
    body = text.encode("utf-8")
    digest = hashlib.sha256(body).hexdigest() + "\n"
    path = out / f"{edition_id}.json"
    # Digest first, JSON last: a crash between the two replaces leaves a mismatch the loader refuses.
    _publish_files([(out / f"{edition_id}.sha256", digest.encode("ascii")), (path, body)])
    return path
