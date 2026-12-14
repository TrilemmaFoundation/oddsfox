-- The high fee can never be below the low fee: a window pair brackets the fee, a single period gives equal bounds.
select trade_id
from {{ ref('trade_pnl') }}
where taker_fee_low > taker_fee_high or maker_fee_low > maker_fee_high
