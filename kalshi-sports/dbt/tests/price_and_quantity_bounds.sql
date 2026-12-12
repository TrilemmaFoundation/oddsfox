select 'trade' as relation_name, trade_id as key_value
from {{ ref('trades') }}
where yes_price_dollars not between 0 and 1 or no_price_dollars not between 0 and 1
   or yes_price_dollars is null or no_price_dollars is null or contracts <= 0
union all
select 'candle', concat_ws('|', market_ticker, period_end)
from {{ ref('candles') }}
where volume < 0 or open_interest < 0 or price_low > price_high
