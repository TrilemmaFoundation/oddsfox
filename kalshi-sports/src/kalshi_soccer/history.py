from __future__ import annotations

import shutil
from collections import deque, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from decimal import Decimal
from time import monotonic, time

from .api import HTTP_WORKERS, ApiError, Kalshi, response_cursor
from .config import exact_decimal, timestamp
from .warehouse import Bronze, bronze_record, connect, state


CANDLE_WINDOW_SECONDS = 3 * 24 * 60 * 60
TRADE_WINDOW_SECONDS = 30 * 24 * 60 * 60
PAGE_LIMIT = 1000
BATCH_WINDOWS = 32
DEFAULT_PREFETCH_BATCHES = 0
DISK_RESERVE = 40 * 1024**3
CURSOR_REPLAY_DETAIL = "Replaying expired cursor"


class CursorCycle(ValueError):
    pass


@dataclass(frozen=True)
class Window:
    dataset: str
    ticker: str
    endpoint: str
    start_ts: int
    end_ts: int
    volume: Decimal

    @property
    def key(self):
        return f"{self.endpoint}|{self.ticker}|{self.start_ts}|{self.end_ts}"


def market_history(market: dict, as_of: int):
    ticker = market["ticker"]
    try:
        times = {
            key: timestamp(market[key]) for key in
            ("created_time", "open_time", "close_time", "settlement_ts")
            if market.get(key) is not None
        }
        first = min(times[key] for key in ("created_time", "open_time") if key in times)
        last = max(times[key] for key in ("close_time", "settlement_ts") if key in times)
        volume = exact_decimal(
            market.get("volume_fp", "0"), "volume_fp", precision=24, scale=2
        )
        if volume < 0:
            raise ValueError("Negative market volume")
        start = first // 60 * 60
        end = min((last // 60 + 1) * 60, as_of // 60 * 60)
        if first > last or start >= end:
            raise ValueError("No usable history window")
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"Invalid history metadata for {ticker}: {exc}") from exc
    return start, end, times.get("settlement_ts"), volume


def windows_for_market(
    market: dict, cutoffs: dict, *, pilot: tuple[int, int] | None = None, as_of: int | None = None
):
    ticker = market["ticker"]
    start, end, settled, volume = market_history(market, int(time()) if as_of is None else as_of)
    if pilot:
        start, end = max(start, pilot[0]), min(end, pilot[1])
    if start >= end:
        raise ValueError(f"No usable history window for {ticker}")
    trade_cutoff = timestamp(cutoffs["trades_created_ts"])
    archived = settled is not None and settled < timestamp(cutoffs["market_settled_ts"])
    series = market["event_ticker"].partition("-")[0]
    candle_path = (
        f"/historical/markets/{ticker}/candlesticks"
        if archived
        else f"/series/{series}/markets/{ticker}/candlesticks"
    )
    for left in range(start, end, CANDLE_WINDOW_SECONDS):
        yield Window(
            "candles", ticker, candle_path, left, min(left + CANDLE_WINDOW_SECONDS, end), volume
        )
    # Trades are cursor-paginated and tiered on execution time independently of settlement.
    for left in range(start, end, TRADE_WINDOW_SECONDS):
        right = min(left + TRADE_WINDOW_SECONDS, end)
        for path, lower, upper in (
            ("/markets/trades", max(left, trade_cutoff - 60), right),
            ("/historical/trades", left, min(right, trade_cutoff + 60)),
        ):
            if lower < upper:
                yield Window("trades", ticker, path, lower, upper, volume)


def prepare_plan(root, plan: str, windows: list[Window], gaps: dict, *, replay_window=None):
    with connect(root) as db:
        db.execute("begin")
        db.execute("update ops.fetches set active = false where plan = ?", [plan])
        for offset in range(0, len(windows), 4096):
            batch = windows[offset : offset + 4096]
            db.execute(
                """
                insert into ops.fetches (plan, work_key, dataset, ticker, endpoint, start_ts, end_ts, market_volume)
                select ?, unnest(?::varchar[]), unnest(?::varchar[]), unnest(?::varchar[]),
                       unnest(?::varchar[]), unnest(?::bigint[]), unnest(?::bigint[]), unnest(?::decimal(24,2)[])
                on conflict (plan, work_key) do update set active = true,
                    market_volume = excluded.market_volume,
                    status = case when ops.fetches.status in ('failed', 'gap') then 'pending' else ops.fetches.status end
            """,
                [
                    plan,
                    [w.key for w in batch],
                    [w.dataset for w in batch],
                    [w.ticker for w in batch],
                    [w.endpoint for w in batch],
                    [w.start_ts for w in batch],
                    [w.end_ts for w in batch],
                    [w.volume for w in batch],
                ],
            )
        if gaps:
            # An empty window restarts from the first page if its gap review is removed.
            db.execute(
                """
                delete from ops.consumed_cursors c using ops.fetches f
                where c.plan = f.plan and c.work_key = f.work_key
                  and f.plan = ? and f.active and f.status = 'empty'
                  and f.work_key in (select unnest(?::varchar[]))
                """,
                [plan, list(gaps)],
            )
            db.executemany(
                """
                update ops.fetches set status = 'gap', detail = ?, updated_at = current_timestamp
                where plan = ? and work_key = ? and active and status in ('pending', 'empty')
            """,
                [(reason, plan, key) for key, reason in gaps.items()],
            )
        if replay_window is not None:
            reset = db.execute(
                """
                update ops.fetches set status = 'pending', cursor = null, rows_loaded = 0,
                       detail = null, updated_at = current_timestamp
                where plan = ? and work_key = ? and active and status = 'complete'
                returning work_key
                """,
                [plan, replay_window],
            ).fetchone()
            if reset is None or replay_window in gaps:
                raise ValueError(f"Expected a completed active window without a gap: {replay_window}")
            db.execute(
                "delete from ops.consumed_cursors where plan = ? and work_key = ?",
                [plan, replay_window],
            )
        if plan == "full":
            state(db, "full_catalog_run", state(db, "catalog_run") or "")
        db.execute("commit")


def _validate_trade(item):
    for field in ("yes_price_dollars", "no_price_dollars"):
        price = exact_decimal(item.get(field), field, precision=18, scale=4)
        if not 0 <= price <= 1:
            raise ValueError(f"{field} is outside 0–1")
    if exact_decimal(item.get("count_fp"), "count_fp", precision=24, scale=2) <= 0:
        raise ValueError("count_fp must be positive")
    block = item.get("is_block_trade")
    if block is not None and not isinstance(block, bool):
        raise ValueError("is_block_trade must be a boolean")


def _validate_candle(item):
    for field in ("price", "yes_bid", "yes_ask"):
        prices = item.get(field)
        if prices is None:
            continue
        if not isinstance(prices, dict):
            raise ValueError(f"{field} must be an object")
        values = {}
        for component in ("open", "high", "low", "close"):
            value = prices.get(f"{component}_dollars")
            if value is None:
                value = prices.get(component)
            if value is not None:
                values[component] = exact_decimal(
                    value, f"{field}.{component}", precision=18, scale=4
                )
        if field == "price" and {"low", "high"} <= values.keys() and values["low"] > values["high"]:
            raise ValueError("price.low exceeds price.high")
    for field in ("volume", "open_interest"):
        value = item.get(f"{field}_fp")
        if value is None:
            value = item.get(field)
        if value is not None and exact_decimal(value, field, precision=24, scale=2) < 0:
            raise ValueError(f"{field} must be nonnegative")


def fetch_page(api: Kalshi, window: Window, cursor: str | None):
    path = window.endpoint
    if window.dataset == "candles":
        params = {"start_ts": window.start_ts, "end_ts": window.end_ts, "period_interval": 1}
        try:
            body = api.get(path, params)
        except ApiError as exc:
            if exc.status != 404:
                raise
            series = window.ticker.partition("-")[0]
            path = (
                f"/series/{series}/markets/{window.ticker}/candlesticks"
                if path.startswith("/historical/")
                else f"/historical/markets/{window.ticker}/candlesticks"
            )
            body = api.get(path, params)
        if body.get("ticker") != window.ticker or not isinstance(body.get("candlesticks"), list):
            raise ValueError(f"Malformed candles response for {window.ticker}")
        records = []
        for item in body["candlesticks"]:
            end_period = item.get("end_period_ts") if isinstance(item, dict) else None
            if type(end_period) is not int:
                raise ValueError(f"Invalid candle period end for {window.ticker}")
            if not window.start_ts <= end_period <= window.end_ts:
                raise ValueError(f"Candle outside requested window for {window.ticker}")
            _validate_candle(item)
            key = f"{window.ticker}|1|{end_period}"
            records.append(bronze_record(item, key, window.ticker, path, window.key))
        return records, None

    params = {
        "ticker": window.ticker,
        "limit": PAGE_LIMIT,
        "min_ts": window.start_ts - 1,
        "max_ts": window.end_ts,
    }
    if cursor:
        params["cursor"] = cursor
    body = api.get(path, params)
    if not isinstance(body.get("trades"), list):
        raise ValueError(f"Malformed trades response for {window.ticker}")
    records = []
    for item in body["trades"]:
        trade_id = item.get("trade_id") if isinstance(item, dict) else None
        if not isinstance(trade_id, str) or not trade_id or item.get("ticker") != window.ticker:
            raise ValueError(f"Unexpected trade identity for {window.ticker}")
        created = item.get("created_time")
        if not isinstance(created, str):
            raise ValueError(f"Invalid trade timestamp for {window.ticker}")
        if window.start_ts <= timestamp(created) < window.end_ts:
            _validate_trade(item)
            records.append(bronze_record(item, trade_id, window.ticker, path, window.key))
    next_cursor = response_cursor(body)
    if next_cursor and next_cursor == cursor:
        raise CursorCycle(f"Repeated cursor for {window.ticker}")
    return records, next_cursor


def _next_batch(root, plan, reserved):
    with connect(root) as db:
        return db.execute(
            """
            select dataset, ticker, endpoint, start_ts, end_ts, market_volume, cursor, rows_loaded, detail
            from ops.fetches
            where plan = ? and active and status = 'pending'
                  and work_key not in (select unnest(?::varchar[]))
            order by ticker, start_ts, endpoint
            limit ?
            """,
            [plan, list(reserved), BATCH_WINDOWS],
        ).fetchall()


def _fetch(api, window, row):
    cursor = row[6]
    try:
        records, next_cursor = fetch_page(api, window, cursor)
        return records, next_cursor, None, False
    except ApiError as exc:
        return [], None, str(exc), exc.status == 400 and _can_replay_cursor(row)
    except CursorCycle as exc:
        return [], None, str(exc), window.endpoint == "/markets/trades" and _can_replay_cursor(row)
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        return [], None, str(exc), False


def _can_replay_cursor(row):
    return bool(row[6] and row[8] != CURSOR_REPLAY_DETAIL)


def _reject_consumed_cursors(root, plan, batch, results):
    candidates = [
        (window.key, cursor)
        for (window, row, _), (_, cursor, _, _) in zip(batch, results, strict=True)
        if cursor and row[6]
    ]
    if not candidates:
        return results
    keys, cursors = zip(*candidates, strict=True)
    with connect(root, read_only=True) as db:
        repeated = {
            key
            for (key,) in db.execute(
                """
                select c.work_key from ops.consumed_cursors c
                join (select unnest(?::varchar[]) as work_key, unnest(?::varchar[]) as cursor)
                    using (work_key, cursor)
                where c.plan = ?
                """,
                [list(keys), list(cursors), plan],
            ).fetchall()
        }
    # Detect a replayed page before adding it to Bronze or its checkpoint.
    return [
        (
            [],
            None,
            "Cursor cycle detected",
            window.endpoint == "/markets/trades" and _can_replay_cursor(row),
        )
        if window.key in repeated
        else result
        for (window, row, _), result in zip(batch, results, strict=True)
    ]


def _checkpoint(db, plan, batch, results):
    changes = []
    resets = []
    consumed = []
    for (window, row, _), (records, cursor, error, expired) in zip(batch, results, strict=True):
        key = window.key
        cumulative = row[7] + len(records)
        if expired:
            status, detail, cursor, cumulative = "pending", CURSOR_REPLAY_DETAIL, None, 0
            resets.append(key)
        elif error:
            status, detail, cursor = "failed", error, row[6]
            print(f"Fetch failed: {key}: {error}", flush=True)
        elif cursor:
            status, detail = "pending", row[8]
        else:
            status, detail = ("complete" if cumulative else "empty"), None
        if not error and not expired and row[6]:
            consumed.append((key, row[6]))
        changes.append((key, status, cursor, cumulative, detail))
    if not changes:
        return
    db.execute("begin")
    if resets:
        db.execute(
            """delete from ops.consumed_cursors
               where plan = ? and work_key in (select unnest(?::varchar[]))""",
            [plan, resets],
        )
    if consumed:
        db.execute(
            """insert or ignore into ops.consumed_cursors
               select ?, unnest(?::varchar[]), unnest(?::varchar[])""",
            [plan, *map(list, zip(*consumed, strict=True))],
        )
    db.execute(
        """
        update ops.fetches f
        set status = u.status, cursor = u.cursor, rows_loaded = u.rows_loaded, detail = u.detail,
            attempts = f.attempts + 1, updated_at = current_timestamp
        from (
            select unnest(?::varchar[]) as work_key, unnest(?::varchar[]) as status,
                   unnest(?::varchar[]) as cursor, unnest(?::bigint[]) as rows_loaded,
                   unnest(?::varchar[]) as detail
        ) u
        where f.plan = ? and f.work_key = u.work_key
        """,
        [*map(list, zip(*changes, strict=True)), plan],
    )
    db.execute("commit")


def _check_disk(root):
    if shutil.disk_usage(root).free < DISK_RESERVE:
        raise RuntimeError(
            "Stopped before loading another batch because the SSD has under 40 GiB free"
        )


def ingest(
    root,
    api: Kalshi,
    plan: str,
    bronze: Bronze,
    *,
    prefetch_batches=DEFAULT_PREFETCH_BATCHES,
    on_checkpoint=None,
):
    if prefetch_batches not in {0, 1}:
        raise ValueError("Prefetch supports at most one batch")
    start = monotonic()
    stats = {"rows": 0, "batches": 0, "dlt_seconds": 0.0, "checkpoint_seconds": 0.0}
    queue = deque()
    reserved = set()
    pool = ThreadPoolExecutor(HTTP_WORKERS)
    try:
        while True:
            while len(queue) < 1 + prefetch_batches:
                _check_disk(root)
                pending = _next_batch(root, plan, reserved)
                if not pending:
                    break
                batch = []
                for row in pending:
                    window = Window(*row[:6])
                    reserved.add(window.key)
                    batch.append((window, row, pool.submit(_fetch, api, window, row)))
                queue.append(batch)
            if not queue:
                break

            batch = queue.popleft()
            results = _reject_consumed_cursors(
                root, plan, batch, [future.result() for _, _, future in batch]
            )
            grouped = defaultdict(list)
            for (window, _, _), (records, _, _, _) in zip(batch, results, strict=True):
                grouped[window.dataset].extend(records)
            _check_disk(root)
            loaded_at = monotonic()
            bronze.write(grouped)
            checkpoint_at = monotonic()
            stats["dlt_seconds"] += checkpoint_at - loaded_at
            with connect(root) as db:
                _checkpoint(db, plan, batch, results)
                stats["checkpoint_seconds"] += monotonic() - checkpoint_at
                stats["rows"] += sum(len(records) for records, _, _, _ in results)
                stats["batches"] += 1
                if on_checkpoint is not None:
                    on_checkpoint(db, stats)
            reserved.difference_update(window.key for window, _, _ in batch)
            if stats["batches"] == 1 or stats["batches"] % 10 == 0:
                print(
                    f"{plan}: {stats['rows']:,} rows loaded across {stats['batches']} batches, "
                    f"{api.requests:,} API calls, {monotonic() - start:.0f}s elapsed",
                    flush=True,
                )
    finally:
        pool.shutdown(wait=True, cancel_futures=True)

    with connect(root) as db:
        summary = db.execute(
            """
            select dataset, status, count(*), coalesce(sum(rows_loaded), 0)
            from ops.fetches where plan = ? and active group by all order by 1, 2
            """,
            [plan],
        ).fetchall()
    print(f"{plan} coverage (dataset, status, windows, loaded rows): {summary}", flush=True)
    stats["elapsed_seconds"] = monotonic() - start
    return stats
