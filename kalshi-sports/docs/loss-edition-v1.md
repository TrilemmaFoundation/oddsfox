# Loss edition, schema 1

`kalshi-soccer export` writes one edition per competition manifest:
`data/exports/<competition id>/<edition id>.json` and `<edition id>.sha256`. The digest file holds the raw lowercase SHA-256 of the JSON bytes followed by a newline. The JSON is UTF-8, has sorted keys, and has a 2-space indent.

An edition contains **aggregates only**. It never holds trade IDs, single-trade prices or per-contract rows. The only timestamps are the data window bounds (`data.first_trade_at`, `data.last_trade_at`). Every segment row covers at least 10 trades, and the export refuses to write otherwise.

## Accounting rule

Each trade is valued at settlement from the **taker's** side. The taker bought `contracts` of `taker_outcome_side` at that side's price.

- `taker_cost = contracts × side_price`
- `taker_payout = contracts × side_value`, where `side_value` is `settlement_value_dollars` for `yes` and `1 − settlement_value_dollars` for `no`
- `taker_pnl = taker_payout − taker_cost`, and `maker_pnl = −taker_pnl` (before fees)
- A trade **loses** when `taker_payout < taker_cost`.

Summed over trades, this equals the result of tracking real positions for each role, because every contract settles at the same value whoever holds it.

Fees are estimated per fill as `rate × fee_multiplier × contracts × P × (1 − P)`, where `P` is the yes price.

- `_low`: unrounded.
- `_high`: rounded up to the cent per fill.
- Kalshi rounds per order, and public data has fills, not orders, so the real fee falls between the two.
- Fee types are effective-dated. Each trade uses its series' latest change in `data_reference/kalshi_fee_changes.json` with `effective_at ≤ traded_at`, taken from Kalshi's `series/fee_changes` history. Maker fees apply only while the effective type is `quadratic_with_maker_fees`.

## Top level

| key | type | meaning |
|---|---|---|
| `schema_version` | `1` | |
| `edition_id` | string | `<competition id>-<YYYY-MM-DD>` (export date, UTC) |
| `generated_at` | string | ISO-8601 UTC to the second, `Z` suffix (also used for `first_trade_at` and `last_trade_at`) |
| `competition` | object | `id`, `name`, `year` from the manifest |
| `data` | object | `source` (text), `first_trade_at`, `last_trade_at` (ISO), `markets`, `trades`, `contracts`, `reported_contracts`, `coverage_ratio` (`contracts / reported_contracts`) |
| `fees` | object | `taker_rate`, `maker_rate`, `maker_fee_series` (count), `fee_series` (count), `source_url`, `source_title`, `fee_changes_source_url` |
| `summary` | Measures | totals across all markets |
| `segments` | object | one array of Segment per dimension (below) |
| `size_stats` | object | return by trade size (below). Editions written before 2026-12-13 do not have it |
| `daily` | array | Daily rows sorted by `date` |
| `external_context` | object | `people` (People or `null`), `notes` (array of `{ "text", "source_title", "source_url" }`, each a cited outside figure shown next to the report) |
| `limitations` | string array | shown on the methods page |

## Measures

Money is in US dollars, rounded to cents. Shares are fractions from 0 to 1, rounded to 6 decimals.

`trades`, `contracts`, `taker_cost`, `taker_payout`, `taker_pnl`, `maker_pnl`, `losing_trades`, `losing_trade_share`, `losing_contract_share`, `losing_cost_share` (dollars spent on losing trades divided by `taker_cost`), `taker_fees_low`, `taker_fees_high`, `maker_fees_low`, `maker_fees_high`, `taker_pnl_after_fees_low` (`taker_pnl − taker_fees_high`), `taker_pnl_after_fees_high` (`taker_pnl − taker_fees_low`), `maker_pnl_after_fees_low` (`maker_pnl − maker_fees_high`), `maker_pnl_after_fees_high` (`maker_pnl − maker_fees_low`).

## Segments

Each Segment row is `{ "bucket": string, "label": string, "sort": integer, ...Measures }`.

| dimension | buckets | covers all trades |
|---|---|---|
| `market_class` | `moneyline`, `match_prop`, `future` | yes |
| `stage` | FIFA stage names, plus `tournament` for futures | yes |
| `phase` | `future`, `pre_match`, `in_play` | yes |
| `price_bucket` | taker side entry price: `01-05`, `06-10`, `11-20`, … `81-90`, `91-94`, `95-99` (cents) | yes |
| `size_bucket` | taker cost in dollars, lower edge included and upper edge excluded (`10k_25k` is $10,000 ≤ cost < $25,000): `lt_10`, `10_100`, `100_1k`, `1k_10k`, `10k_25k`, `25k_50k`, `50k_100k`, `ge_100k` | yes |
| `series` | `series_ticker`; label is the series title | yes |
| `match` | `match_number`; label `"<home> v <away>"`; only fixture markets | no |
| `team` | team code; label is the team name; fixture markets whose `yes_option` is that team | no |

The `sort` field gives the display order: bucket order for ordered dimensions, and descending `taker_pnl` loss for `series`, `match` and `team`.

## Size stats

`{ "clusters": integer, "correlations": { "bucket_rank", "trade_size_return", "trade_size_win" }, "rows": array }`. Each row is `{ "bucket", "label", "sort", "clusters", "return", "std_error", "price_mix_return", "over_clusters", "over_return", "over_std_error", "under_return", "gap", "gap_std_error" }`, one per size bucket, sorted by `sort`.

Trades are `gold.trade_pnl` rows with `taker_cost > 0`. Let `net = taker_pnl − taker_fee_low` (the same as `taker_pnl_after_fees_high`).

- A **cluster** is `m<match_number>` for a fixture market, otherwise the market's `event_ticker`. Trades in one cluster are correlated: they settle on the same match or event.
- For a set S of trades with `k` clusters, `return = Σ net / Σ taker_cost`, and `std_error = sqrt( k/(k−1) × Σ_c (net_c − return × cost_c)² ) / Σ taker_cost`, where `net_c` and `cost_c` are the cluster's sums within S. `std_error` is null when `k < 2`.
- `price_mix_return` for S = `Σ (taker_cost × r_pb) / Σ taker_cost`, where `r_pb` is the return over all trades in the trade's `price_bucket`. It is the return S would have if each trade earned the average return of its entry price.
- In a row, `clusters`, `return`, `std_error` and `price_mix_return` use S = the trades in that size bucket. `over_clusters`, `over_return` and `over_std_error` use S = the trades in that bucket and every larger bucket.
- `under_return` is the return of the trades in every smaller bucket, and `gap = over_return − under_return`: the row's bucket is the cutoff between large and small trades. With `C_o` and `C_u` the total cost over and under the cutoff, `gap_std_error = sqrt( k/(k−1) × Σ_c ( (net_o,c − over_return × cost_o,c) / C_o − (net_u,c − under_return × cost_u,c) / C_u )² )` over all `k` clusters, where a cluster with no trades on one side contributes zero for that side. All three are null in the smallest bucket's row.
- `correlations.trade_size_return` is the Pearson correlation of `log10(taker_cost)` with `net / taker_cost` over trades. `trade_size_win` is the same with 1 for a trade that does not lose and 0 for one that does. `bucket_rank` is the rank correlation between `sort` and `return` across the rows (Pearson correlation of the ranks; tied values take the lowest rank).
- The top-level `clusters` counts the distinct clusters over all trades.

Counts are integers. Returns, standard errors and correlations are rounded to 6 decimals. A value that is undefined is `null`.

## Daily

`{ "period_start": "YYYY-MM-DD", "date": "YYYY-MM-DD", "trades", "taker_cost", "taker_pnl", "taker_fees_low", "taker_fees_high", "cum_taker_pnl", "cum_taker_fees_low", "cum_taker_fees_high" }`.

- Each trade is grouped by the UTC date it traded, not its settlement date.
- A row usually covers one day, with `period_start = date`.
- A day with fewer than 10 trades is merged forward into the next day, so `period_start` is that first sparse day and `date` is the period's last day. Periods are consecutive, don't overlap, and each covers at least 10 trades.
- If the final period would still have fewer than 10 trades, it merges backward into the previous row instead.
- Running totals are unaffected.

## People

`null` when no credible published figure exists. Otherwise:
`{ "traders": integer, "scope": string, "source_title": string, "source_url": string, "published": "YYYY-MM-DD", "avg_net_taker_loss_per_trader": number }`

- The average is `−summary.taker_pnl_after_fees_high / traders`. It is a group average, not a count of people who lost.
- The source data comes from `data_reference/<competition id>_external_context.json`.

## Export guards

The export refuses to write when:

- any market in scope is not finalized
- a settlement value is null
- `gold.fetch_coverage` has a `failed` window
- `coverage_ratio` is below 0.999
- any segment row has fewer than 10 trades
- the external-context file is missing, or a note is not a `{text, source_title, source_url}` object
