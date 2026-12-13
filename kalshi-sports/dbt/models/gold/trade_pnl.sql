{{ config(materialized='table') }}

{% set taker_rate = var('kalshi_taker_fee_rate') %}
{% set maker_rate = var('kalshi_maker_fee_rate') %}

with markets as (
    select m.market_ticker, m.series_ticker, m.scope, m.settlement_value_dollars,
           l.is_moneyline,
           f.match_number, f.kickoff_utc, f.stage, f.home_team, f.home_code, f.away_team, f.away_code,
           {{ yes_team('m.yes_option') }} as yes_team
    from {{ ref('markets') }} m
    join {{ ref('series') }} s on s.series_ticker = m.series_ticker
    left join {{ ref('fixture_events') }} l on l.event_ticker = m.event_ticker
    left join {{ ref('fixtures') }} f on f.fixture_id = l.fixture_id
), priced as (
    select t.market_ticker, t.traded_at, t.contracts, m.series_ticker, m.scope, m.is_moneyline,
           m.match_number, m.kickoff_utc, m.stage, m.home_team, m.home_code, m.away_team, m.away_code,
           m.yes_team, t.yes_price_dollars as yes_price,
           case t.taker_outcome_side when 'yes' then t.yes_price_dollars
                when 'no' then t.no_price_dollars end as taker_price,
           case t.taker_outcome_side when 'yes' then m.settlement_value_dollars
                when 'no' then 1 - m.settlement_value_dollars end as side_value
    from {{ ref('trades') }} t
    join markets m on m.market_ticker = t.market_ticker
), fee_priced as (
    select p.*, fp.fee_type, fp.fee_multiplier
    from priced p
    join {{ ref('series_fee_periods') }} fp
      on fp.series_ticker = p.series_ticker
     and p.traded_at >= fp.valid_from and p.traded_at < fp.valid_to
), costed as (
    select *,
        cast(contracts * taker_price as decimal(18, 6)) as taker_cost,
        cast(contracts * side_value as decimal(18, 6)) as taker_payout
    from fee_priced
), settled as (
    select *, taker_payout - taker_cost as taker_pnl
    from costed
)
select
    market_ticker,
    series_ticker,
    case when scope = 'tournament' then 'future'
         when scope = 'fixture' and is_moneyline then 'moneyline'
         when scope = 'fixture' then 'match_prop' end as market_class,
    case when scope = 'tournament' then 'tournament' else stage end as stage,
    case when scope = 'tournament' then 'future'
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
    match_number,
    case when yes_team = home_team then home_code
         when yes_team = away_team then away_code end as team_code,
    contracts,
    taker_cost,
    taker_payout,
    taker_pnl,
    -taker_pnl as maker_pnl,
    taker_payout < taker_cost as is_losing,
    cast({{ kalshi_fee('contracts', 'yes_price', taker_rate, 'fee_multiplier', false) }} as decimal(18, 12)) as taker_fee_low,
    cast({{ kalshi_fee('contracts', 'yes_price', taker_rate, 'fee_multiplier', true) }} as decimal(18, 12)) as taker_fee_high,
    cast(case when fee_type = 'quadratic_with_maker_fees'
         then {{ kalshi_fee('contracts', 'yes_price', maker_rate, 'fee_multiplier', false) }}
         else 0 end as decimal(18, 12)) as maker_fee_low,
    cast(case when fee_type = 'quadratic_with_maker_fees'
         then {{ kalshi_fee('contracts', 'yes_price', maker_rate, 'fee_multiplier', true) }}
         else 0 end as decimal(18, 12)) as maker_fee_high
from settled
