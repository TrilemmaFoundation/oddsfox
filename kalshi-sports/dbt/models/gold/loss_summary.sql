{# One row. Guard inputs (unfinalized, null settlement, coverage) and fee settings travel with the totals. #}
with trades as (
    select {{ loss_measures() }}
    from {{ ref('trade_pnl') }}
), markets as (
    select count(*) as markets,
           count(*) filter (where market_status is distinct from 'finalized') as unfinalized_markets,
           count(*) filter (where settlement_value_dollars is null) as null_settlement_markets,
           sum(reported_contract_volume) as reported_contracts
    from {{ ref('markets') }}
), fee_series as (
    select count(distinct series_ticker) as fee_series,
           count(distinct series_ticker) filter (where fee_type = 'quadratic_with_maker_fees') as maker_fee_series
    from {{ ref('series_fee_periods') }}
    where series_ticker in (select series_ticker from {{ ref('markets') }})
), span as (
    select min(traded_at) as first_trade_at, max(traded_at) as last_trade_at
    from {{ ref('trades') }}
)
select
    t.*,
    m.markets, m.unfinalized_markets, m.null_settlement_markets, m.reported_contracts,
    t.contracts / nullif(m.reported_contracts, 0) as coverage_ratio,
    s.first_trade_at, s.last_trade_at,
    {{ var('kalshi_taker_fee_rate') }} as taker_fee_rate,
    {{ var('kalshi_maker_fee_rate') }} as maker_fee_rate,
    f.fee_series, f.maker_fee_series
from trades t
cross join markets m
cross join fee_series f
cross join span s
