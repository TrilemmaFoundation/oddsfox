-- Every valued trade has at least one candidate fee period, and its fee low is not above its high.
select trade_id, fee_candidates, taker_fee_low, taker_fee_high
from {{ ref('trade_pnl') }}
where fee_candidates < 1 or taker_fee_low > taker_fee_high
