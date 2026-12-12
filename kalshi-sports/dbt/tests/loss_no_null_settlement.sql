-- A traded market without a settlement value would silently drop out of payout sums.
select m.market_ticker
from {{ ref('markets') }} m
where m.settlement_value_dollars is null
  and m.market_ticker in (select market_ticker from {{ ref('trade_pnl') }})
