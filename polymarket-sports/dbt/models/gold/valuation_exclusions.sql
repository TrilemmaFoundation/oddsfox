{# Trades and markets left out of valuation, one row per reason. Each trade has one reason (valuation_reasons), so the trades column adds up with trade_pnl to the silver rows. Market reasons count every market with that status (contracts are reported volume); trade reasons count the trades (contracts are file contracts). #}
with trade_reasons as (
    select r.reason, count(*) as trades, count(distinct t.condition_id) as markets,
           sum(t.contracts) as contracts
    from {{ ref('valuation_reasons') }} r
    join {{ ref('trades') }} t using (trade_id)
    where r.reason <> 'valued'
    group by 1
), market_reasons as (
    select 'unresolved' as reason, count(*) as markets, coalesce(sum(reported_volume), 0) as contracts
    from {{ ref('markets') }}
    where uma_status is distinct from 'resolved'
    union all
    select 'no_fee_period', count(*), coalesce(sum(reported_volume), 0)
    from {{ ref('markets') }}
    where uma_status = 'resolved'
      and (fee_type is null or fee_type not in (select fee_type from {{ ref('fee_periods') }}))
)
select m.reason, m.markets, m.contracts, coalesce(r.trades, 0) as trades
from market_reasons m
left join trade_reasons r using (reason)
union all
select reason, markets, contracts, trades
from trade_reasons
where reason in ('no_token_match', 'before_first_fee_period')
