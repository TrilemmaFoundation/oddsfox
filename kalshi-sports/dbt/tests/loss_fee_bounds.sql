-- The rounded-up fee estimate can never be below the unrounded one.
select market_ticker, trade_date
from {{ ref('trade_pnl') }}
where taker_fee_low > taker_fee_high or maker_fee_low > maker_fee_high
