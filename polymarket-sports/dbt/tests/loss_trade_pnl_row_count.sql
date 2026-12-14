-- Every silver trade is valued in trade_pnl exactly once, or excluded for exactly one reason.
-- Counts and contracts must both reconcile, the valued set must equal the 'valued' reason set,
-- and trade_pnl must hold no duplicate trade. Any row returned is a failure.
with silver as (
    select count(*) as n, sum(contracts) as c from {{ ref('trades') }}
), valued as (
    select count(*) as n, sum(contracts) as c, count(distinct trade_id) as distinct_n
    from {{ ref('trade_pnl') }}
), excluded as (
    select count(*) as n, sum(t.contracts) as c
    from {{ ref('valuation_reasons') }} r
    join {{ ref('trades') }} t using (trade_id)
    where r.reason <> 'valued'
), problems as (
    select 'valued and excluded rows do not add up to silver rows' as problem
    from silver, valued, excluded
    where valued.n + excluded.n <> silver.n
    union all
    select 'valued and excluded contracts do not add up to silver contracts'
    from silver, valued, excluded
    where abs(coalesce(valued.c, 0) + coalesce(excluded.c, 0) - silver.c) > 0.000001
    union all
    select 'trade_pnl holds a duplicate trade' from valued where distinct_n <> n
    union all
    select 'trade_pnl rows are not the trades whose reason is valued'
    from (
        select trade_id from {{ ref('trade_pnl') }}
        except
        select trade_id from {{ ref('valuation_reasons') }} where reason = 'valued'
    )
    union all
    select 'a trade whose reason is valued is missing from trade_pnl'
    from (
        select trade_id from {{ ref('valuation_reasons') }} where reason = 'valued'
        except
        select trade_id from {{ ref('trade_pnl') }}
    )
)
select problem from problems
