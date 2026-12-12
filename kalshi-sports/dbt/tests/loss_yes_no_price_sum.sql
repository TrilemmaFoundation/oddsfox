-- Kalshi quotes both sides of a contract, so the yes and no prices must sum to one.
select trade_id, yes_price_dollars, no_price_dollars
from {{ ref('trades') }}
where yes_price_dollars + no_price_dollars <> 1
