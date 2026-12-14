-- Feed prices must be strictly between 0 and 1, and sizes positive. A price of exactly 0 or 1 is
-- not valued by the model (its settlement and fee are not defined here), so the build fails and
-- the contract's Polymarket section says so. Each restated taker price is strictly inside (0, 1).
select 'feed price is 0 or 1, or outside (0, 1): prices of exactly 0 or 1 are not valued, see docs/loss-edition-v1.md (Polymarket)' as problem,
       cast(trade_id as varchar) as key_value
from {{ ref('trades') }}
where price is null or price <= 0 or price >= 1
union all
select 'feed size is null or not positive', cast(trade_id as varchar)
from {{ ref('trades') }}
where contracts is null or contracts <= 0
union all
select 'restated taker price is not strictly inside (0, 1)', cast(trade_id as varchar)
from {{ ref('trade_pnl') }}
where taker_price <= 0 or taker_price >= 1
