-- A valued trade without a settlement value would silently drop out of payout sums.
select trade_id
from {{ ref('trade_pnl') }}
where taker_payout is null or taker_cost is null or taker_pnl is null
