{{ config(materialized='table') }}

{# One row per valued taker trade. Trades of unresolved markets, markets without a measured fee type, and trades with no candidate fee period are excluded. Each is counted in valuation_exclusions. The fee bounds are the least and greatest candidate fee in USD (fees.fee_range), each candidate computed on its own. #}
with valued as (
    select t.trade_id, t.condition_id, t.token_id, t.side, t.contracts, t.price, t.traded_at,
           m.market_class, m.series, m.event_slug, m.match_number, m.team_code, m.fee_type,
           f.stage, f.kickoff_utc, tok.settlement_value
    from {{ ref('trades') }} t
    join {{ ref('markets') }} m on m.condition_id = t.condition_id
    join {{ ref('market_tokens') }} tok
      on tok.condition_id = t.condition_id and tok.token_id = t.token_id
    left join {{ ref('fixtures') }} f on f.match_number = m.match_number
    where m.uma_status = 'resolved'
      and m.fee_type in (select fee_type from {{ ref('fee_periods') }})
      and exists (select 1 from {{ ref('trade_fee_candidates') }} c where c.trade_id = t.trade_id)
), fee_inputs as (
    -- Each candidate with the trade's size and price, in double precision for the fee arithmetic.
    select v.trade_id, p.exchange,
           cast(p.rate as double) as rate, cast(p.exponent as double) as exponent,
           p.base, p.fee_in_shares,
           cast(v.contracts as double) as size, cast(v.price as double) as price
    from valued v
    join {{ ref('trade_fee_candidates') }} c on c.trade_id = v.trade_id
    join {{ ref('fee_periods') }} p on p.period_id = c.period_id
), candidate_fees as (
    select trade_id, exchange,
        case when fee_in_shares
             -- Net size of a netted BUY: gross = size / (1 - rate (1 - p)), fee = rate gross p(1-p).
             then rate * (size / (1 - rate * (1 - price))) * price * (1 - price)
             when base = 'min(p,1-p)'
             then rate * size * power(least(price, 1 - price), exponent)
             else rate * size * power(price * (1 - price), exponent)
        end as fee
    from fee_inputs
), fee_bounds as (
    select trade_id,
           min(fee) as fee_low, max(fee) as fee_high,
           count(*) as fee_candidates,
           count(*) filter (where exchange = 'V1') as v1_candidates,
           count(*) filter (where exchange = 'V2') as v2_candidates
    from candidate_fees
    group by trade_id
), priced as (
    select v.*, b.fee_low, b.fee_high, b.fee_candidates, b.v1_candidates, b.v2_candidates,
           -- Restated to the taker's side: a sell at p is buying the complement at 1 - p.
           case when v.side = 'BUY' then v.price else 1 - v.price end as taker_price,
           case when v.side = 'BUY' then v.settlement_value else 1 - v.settlement_value end
               as side_value
    from valued v
    join fee_bounds b using (trade_id)
), costed as (
    select p.*,
        cast(p.contracts * p.taker_price as decimal(24, 12)) as taker_cost,
        cast(p.contracts * p.side_value as decimal(24, 12)) as taker_payout
    from priced p
), settled as (
    select c.*, c.taker_payout - c.taker_cost as taker_pnl
    from costed c
)
select
    trade_id,
    condition_id,
    fee_type,
    event_slug,
    market_class,
    series,
    case when market_class = 'future' then 'tournament' else stage end as stage,
    case when market_class = 'future' then 'future'
         when traded_at < kickoff_utc then 'pre_match'
         else 'in_play' end as phase,
    case when taker_price * 100 <= 5 then '01-05'
         when taker_price * 100 <= 10 then '06-10'
         when taker_price * 100 <= 20 then '11-20'
         when taker_price * 100 <= 30 then '21-30'
         when taker_price * 100 <= 40 then '31-40'
         when taker_price * 100 <= 50 then '41-50'
         when taker_price * 100 <= 60 then '51-60'
         when taker_price * 100 <= 70 then '61-70'
         when taker_price * 100 <= 80 then '71-80'
         when taker_price * 100 <= 90 then '81-90'
         when taker_price * 100 <= 94 then '91-94'
         else '95-99' end as price_bucket,
    case when taker_cost < 10 then 'lt_10'
         when taker_cost < 100 then '10_100'
         when taker_cost < 1000 then '100_1k'
         when taker_cost < 10000 then '1k_10k'
         when taker_cost < 25000 then '10k_25k'
         when taker_cost < 50000 then '25k_50k'
         when taker_cost < 100000 then '50k_100k'
         else 'ge_100k' end as size_bucket,
    cast(traded_at at time zone 'UTC' as date) as trade_date,
    traded_at,
    match_number,
    team_code,
    taker_price,
    contracts,
    taker_cost,
    taker_payout,
    taker_pnl,
    -taker_pnl as maker_pnl,
    taker_payout < taker_cost as is_losing,
    cast(fee_low as decimal(24, 12)) as taker_fee_low,
    cast(fee_high as decimal(24, 12)) as taker_fee_high,
    cast(0 as decimal(24, 12)) as maker_fee_low,
    cast(0 as decimal(24, 12)) as maker_fee_high,
    fee_candidates,
    -- Which cause, if any, makes the bounds differ: the V1 to V2 cutover, or the July 0.03 to 0.05
    -- change (two V2 candidates).
    case when fee_low = fee_high then 'none'
         when v1_candidates > 0 and v2_candidates > 0 then 'cutover'
         when v2_candidates > 1 then 'july_window'
         else 'v1_cohort' end as fee_range_cause
from settled
