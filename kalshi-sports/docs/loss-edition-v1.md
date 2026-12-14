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

## Polymarket

`polymarket-sports export` writes `data/editions/<competition id>/<edition id>.json` and `.sha256` in the git-ignored `polymarket-sports/data/` directory. It is not written to the website repository. The competition id is `fifa_world_cup_2026_polymarket` and `venue` is `"polymarket"`. The file uses the schema above, with these differences. The JSON is replaced last, so a crash between the two writes leaves a digest the loader refuses, not a mismatched pair that passes.

- **Accounting.** Taker trades only, from the Data API `taker_only` feed. A BUY at price `p` costs `contracts × p` and pays `contracts × value` of its token. A SELL at `p` is a taker buy of the other token at `1 − p`, so its bucket and its cost use `1 − p`. Each trade is held to settlement, so `maker_pnl = −taker_pnl` before fees. A position sold before settlement is not valued at its sale price.
- **Prices.** A feed price of exactly 0 or 1 is not valued: its fee and settlement are not defined in this model. The build fails (`price_and_quantity_bounds`) and names the trade. No such price occurs in the full feed.
- **Fees.** The fee periods, measured on Polygon receipts, are in `data_reference/polymarket_fee_periods.json` (the `schema` key states the rule). A fill's candidate periods are those that may be in force at its time for its market's fee type, negRisk flag, side and createdAt cohort: in each group the latest period certainly in force and every later period whose start may have passed. A period ends at its `effective_until`, and a candidate's fee is `rate × size × base^exponent` in USD (`base` is `p(1 − p)`, or `min(p, 1 − p)` for pre-V2 SELL fills). The edition's `taker_fees_low` and `taker_fees_high` are the least and greatest candidate fee of each trade, each computed on its own. Two causes give a range: the V1 to V2 cutover (each market moved between about 2026-04-07 and 2026-05-28, so a trade in that span may have been on either exchange), and the 0.03 to 0.05 change of 2026-07-10 between 02:30:41 and 03:29:41 UTC, per market. Elsewhere the two are equal. The after-fee figures follow the Kalshi convention: `taker_pnl_after_fees_low = taker_pnl − taker_fees_high` and `taker_pnl_after_fees_high = taker_pnl − taker_fees_low`. Builder fees and maker rebates are not in the totals.
- **Netted buys.** On the pre-V2 exchange a BUY's fee is withheld from its shares: the Data API size is the net shares received, and the withheld shares are the fee, worth `(gross − net) × price`. Cost and contracts stay on the net size, so the withheld shares appear only in `taker_fees_*`.
- **`fees`** is `{ "model": "polymarket", "schedules": [{ "fee_type", "rate", "exponent", "markets" }], "builder_fee_share": { "estimate", "sample_trades" }, "source_url", "source_title" }`. `schedules` has one row per distinct `(fee_type, rate, exponent)` among the periods that were a candidate for a valued trade. `markets` counts the distinct markets with at least one valued trade for which such a period was a candidate, so a market whose trades use two periods is counted once per row. The periods and their cohorts, sides and windows are described in `limitations`. `builder_fee_share` is read from `data_reference/polymarket_fee_sample.json`: its `builder_fee_share` (the share of all sampled on-chain taker fees carried by builder-routed fills) and `sample_transactions`.
- **`traders`** replaces `people`, which is `null`: `{ "taker_wallets", "losing_taker_wallets", "losing_share", "basis" }`. A wallet loses when its taker P&L after the low fee is negative (`taker_pnl − taker_fees_low`, as in `size_stats`). `losing_share = losing_taker_wallets / taker_wallets`. Wallets are not people.
- **Segments** are the same dimensions, with these key rules:
  - `series` is `sportsMarketType` for fixture markets (for example `moneyline` or `totals`, labelled capitalised). For futures it is the Gamma event slug, labelled with the event title.
  - `series` buckets under 10 trades fold into an `other` row, labelled `Other`. If that `other` row is itself under 10 trades, it is dropped and `limitations` says that series with fewer than 10 trades are left out, without printing a count.
  - `match` and `team` buckets under 10 trades are dropped, not folded: a folded `other` would mix unrelated matches or teams.
  - `match` is the fixture's match number, and `team` is set for moneyline markets only. Kalshi sets a team on each team option; here the Gamma moneyline slug names the team, while draws, totals, props and futures have no team. A team therefore appears only in moneyline segments.
- **Exclusions** are disclosed in `limitations`, each with its reason, its counts, and its contract count. A reason is one predicate per trade or market, so every silver trade is either valued or excluded for exactly one reason:
  - markets whose settlement is not final (UMA status not resolved);
  - markets whose fee type has no measured fee period;
  - trades whose outcome token is not one of their market's tokens (`no_token_match`);
  - trades with no candidate fee period: placed before the first measured period of their fee type and cohort (for example a netted BUY before its cohort's first period).
  A count under 10 trades is printed as "fewer than 10 trades".
- **Reference.** Each market's trade feed is compared with Gamma's reported volume. A feed within 0.01% of it is `matched`. A feed further away is a `volume_mismatch`, and its trades are valued from the feed and disclosed in `limitations` with the count of such markets and their summed absolute and net gap in contracts. A market with no `volume` key in Gamma has `no_reported_volume`: its trades are valued and included in the totals, and `limitations` gives its market count, trade count and contracts. A market with neither a trade file nor a volume is counted as `no_reported_volume`, not dropped. `limitations` also gives the valued trades and contracts of all such markets and of the markets whose feed did not match, with their share of the totals, and the counts of the neg-risk cohort that rests on the formula.
- **Coverage.** `coverage_ratio` is the valued contracts of markets that have a reported volume, divided by the reported volume of all markets with one. It is not `contracts / reported_contracts`: the numerator leaves out the valued contracts of markets with no reported volume, and the denominator is the reported volume alone.
- **Export guards.** The export refuses an edition when any of these holds:
  - the last `dbt build` has a failing or missing test, or no run results;
  - the build marker is missing or stale (the warehouse changed after its last complete build);
  - a scope row has status `gap`;
  - a market has a reported volume above zero but no trade file;
  - `coverage_ratio` is below 0.999;
  - the absolute feed-minus-reported gap over `volume_mismatch` markets is above 0.001 of reported volume;
  - a segment row or a daily row has fewer than 10 trades;
  - a note in `limitations` prints a trade count under 10;
  - the edition text holds a wallet address or transaction hash (`0x` followed by 40 or 64 hex digits);
  - the external-context file is missing or malformed.
- The external-context file, `data_reference/fifa_world_cup_2026_polymarket_external_context.json`, holds `people: null`, `notes`, `fees_source`, `builder_fee_share` and `limitations`.
