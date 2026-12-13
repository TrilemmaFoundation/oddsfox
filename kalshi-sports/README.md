# Kalshi soccer warehouse

A local dlt → DuckDB Bronze → dbt Silver and Gold pipeline. Its first dataset is the 2026 men's World Cup finals tournament. It covers standalone Kalshi contracts for sporting outcomes, settlements, public trades, and native one-minute candles. The [FIFA fixture reference](data_reference/fifa_2026_fixtures.csv) has all 104 matches. The [competition manifest](data_reference/world_cup_2026.json) controls discovery and overrides. The [scope snapshot](data_reference/world_cup_2026_scope.csv) records the verified catalog decisions.

## Setup

Use Apple Silicon Python 3.13.13 and uv 0.13.13. From this folder:

```sh
uv sync --locked
```

The pipeline only writes inside a mounted data volume, which keeps a long backfill off the system disk. The default volume is `/Volumes/Mac SSD` and the default data directory is `data/` in this folder. On another machine, set `KALSHI_VOLUME_ROOT` to the mount point that holds your data (`/` works on most Linux systems), and set `KALSHI_DATA_DIR` to an absolute path inside it if the data should live somewhere other than `data/`. The tests need neither: they build a small warehouse in a temporary folder. The DuckDB file, dlt state, dbt logs, and spill files stay in the data directory. Kalshi public reads require internet access and use no credentials.

The lockfile uses dlt 1.33.0, DuckDB 2.0.1, dbt Core 1.12.8, and dbt-duckdb 1.11.1. The Apple Silicon dbt v2.0.14 smoke test hit a storage-version error opening a dlt-created DuckDB 2.0.1 file. The CLI handles the on-demand jobs and serializes warehouse writers.

## Runbook

```sh
uv run --locked kalshi-soccer discover   # Refresh Kalshi series, events, milestones and contract metadata.
uv run --locked kalshi-soccer pilot      # Three bounded samples, followed by a candidate dbt build.
uv run --locked kalshi-soccer backfill   # Resume or ingest all planned history and publish when validated.
uv run --locked kalshi-soccer status           # Read the last committed progress snapshot during a run.
uv run --locked kalshi-soccer status --details # Query fetch states and unresolved catalog decisions while idle.
uv run --locked kalshi-soccer rebuild    # Rebuild and publish from local data after all fetch windows are accounted for.
```

`backfill` and `pilot` discover the catalog on first use. Later runs reuse it. Run `discover` to refresh it deliberately. For a lower REST request rate, pass `--rate 3` before the command. The first pilot took about 70 seconds and loaded 51,259 trade records and 187 candles across three contracts. A full backfill has roughly 140,000 candle requests alone. Allow for several hours or longer depending on exchange latency, paging, and throttling. On macOS, `caffeinate -i uv run --locked kalshi-soccer backfill` keeps the laptop awake while the job runs.

Full backfills prefetch one batch by default. Use `uv run --locked kalshi-soccer --prefetch-batches 0 backfill` to run a backfill without prefetch. The pilot defaults to zero prefetched batches.

The fetch ledger records the active windows and cursors. Use Ctrl-C to interrupt a foreground run, then rerun the same command to resume. The loader recovers pending dlt packages before loading new batches. Some raw records may repeat after a crash between a dlt load and its checkpoint. Silver deduplicates those records at their source grain. A malformed page fails only its own window and retains the previous cursor. If the live trade API sends a repeated cursor, the loader can replay that window once from the first page. A repeated cycle leaves the window failed. Workers share the `Retry-After` cooldown, including when Kalshi sends an HTTP date. The loader stops before the next batch if free SSD space drops below 40 GiB.

If an older run committed a malformed record and the exchange has corrected its payload, get the exact active `work_key` from `ops.fetches` while the writer is stopped. Run `uv run --locked kalshi-soccer backfill --replay-window 'WORK_KEY'` for a completed full-backfill window, or use `pilot` for a completed pilot window. This resets that window's cursor and row count, then continues the normal plan. Bronze retains the original response. Silver uses the newer payload when the source tier and record key are the same. If an interrupted replay has already reset the window, resume with the ordinary command. Gold still requires a successful dbt build before publication.

`status` reads `data/progress.json` without opening DuckDB. Check the snapshot time to see how recent it is. Older runs without a snapshot report through `data/backfill.log`. Use `status --details` with the pipeline stopped. Close any external SQL reader before starting a writer.

If dbt fails after all active full-backfill fetch windows are complete, empty, or reviewed gaps, run `rebuild` to retry the build and publication from local data without calling Kalshi. DuckDB writes temporary dbt files under `spill/` in the configured data directory.

A successful full build switches the stable `gold` views together. A failed catalog refresh keeps the prior catalog active. After a successful refresh, run `backfill` to reconcile the plan with the new catalog before using `rebuild`. Catalog gaps and failed fetches are visible in `ops.event_scope` and `ops.fetches`. Review a gap against Kalshi before adding its ticker or exact work key with a reason to the competition manifest. An exact work key can cover a fetch that returned no rows. Removing that review lets the backfill fetch the empty window again from the first page. Run `discover` again after changing catalog decisions. A failed release keeps the previous Gold results. The pilot builds `pilot_silver` and `pilot_gold` for the selected contracts and time bounds. Its tables are ready to query after the pilot reports a successful build.

## Query the warehouse

Use the locked DuckDB Python client between writes:

```sh
uv run --locked python - <<'PY'
from kalshi_soccer.warehouse import connect, data_directory
with connect(data_directory(), read_only=True) as db:
    print(db.execute('''
        select home_team, away_team, fifa_home_goals, fifa_away_goals,
               fifa_result_resolution, yes_option, kalshi_result, settlement_value_dollars
        from gold.fixture_markets
        where match_number = 104 and is_moneyline
    ''').fetchall())
    print(db.execute('''
        select dataset, status, count(*) as windows
        from gold.fetch_coverage group by all order by 1, 2
    ''').fetchall())
PY
```

After a successful pilot, replace `gold` with `pilot_gold` in these examples. `silver.trades` preserves exact trade prices and quantities. `silver.candles` contains native one-minute observations. `gold.market_price_hourly` groups candles by UTC interval start. `gold.market_price_daily` aggregates the hourly results and preserves missing prices as NULL. `gold.market_outcomes` stays at one row per contract. Use `gold.fixture_markets` for fixture joins and `gold.world_cup_coverage` to review fixture and contract coverage.

## Loss edition

The `gold.trade_pnl` model values each trade from the taker's side at settlement. `gold.loss_summary`, `gold.loss_by_segment`, `gold.loss_daily` and `gold.loss_size_stats` aggregate it, and they publish with the other Gold views. The fee settings are dbt vars in `dbt/dbt_project.yml`: `kalshi_taker_fee_rate`, `kalshi_maker_fee_rate`, and the team-name aliases. Fee types follow the effective-dated changes in [the fee-change history](data_reference/kalshi_fee_changes.json).

```sh
uv run --locked kalshi-soccer export
```

The export reads the published Gold views only and writes `data/exports/<competition id>/<edition id>.json` with a matching `.sha256`, following [the loss edition schema](docs/loss-edition-v1.md). It refuses to write when a market in scope is not finalized, a settlement value is null, a fetch window failed, coverage is below 0.999, or any segment row has fewer than 10 trades. Daily rows merge sparse days forward until each covers at least 10 trades. Optional context comes from `data_reference/<competition id>_external_context.json`.

## Measure throughput

The backfill reports time in HTTP requests, the rate limiter, dlt, and ledger commits. HTTP request and limiter durations are summed across workers and can overlap. dbt reports elapsed time and one-second samples of its process RSS and spill bytes. A null sampled peak means the measurement was unavailable.

Compare all four modes using the same local HTTP replay and three fresh scratch warehouses per mode.

```sh
mkdir -p data/benchmark
uv run --locked python scripts/benchmark_backfill.py \
  --scratch data/benchmark --output data/benchmark/offline.json
```

With the existing backfill stopped and its warehouse idle, compare the selected mode against the serial baseline on the same archived windows at six requests per second. The benchmark caps live trade windows at three minutes to keep pagination within the request budget. It reads the completed warehouse's catalog and commits history only in temporary SSD databases.

```sh
uv run --locked python scripts/benchmark_backfill.py \
  --scratch data/benchmark --output data/benchmark/live-rerun.json \
  --idle-warehouse "$PWD/data" --candidate stdlib 1
```

Use a fresh `.json` report path for each run. The report includes canonical fingerprints with their source endpoints, coverage, retries, rate limits, and throughput. It marks the candidate eligible when exact coverage and canonical results match across trials, median committed windows per minute improve by at least 10%, and 429s do not increase. One-batch prefetch passed the World Cup live comparison across three pairs of 96 windows. It raised median throughput by 35.2% with exact output matches and zero HTTP 429 responses in both modes. To compare modes manually, use `--transport {stdlib,pooled}` and `--prefetch-batches {0,1}` before the command.

## Checks and sources

```sh
uv run --locked python -m unittest discover -s tests -v
```

- [Official FIFA calendar API snapshot source](https://api.fifa.com/api/v3/calendar/matches?language=en&count=120&idCompetition=17&idSeason=285023)
- [Official FIFA results and fixtures](https://www.fifa.com/en/tournaments/mens/worldcup/canadamexicousa2026/articles/match-schedule-fixtures-results-teams-stadiums)
- [Kalshi historical API](https://docs.kalshi.com/getting_started/historical_data)
