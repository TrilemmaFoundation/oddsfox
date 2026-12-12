select 'candle' as relation_name, concat_ws('|', market_ticker, interval_minutes, period_end) as key_value
from {{ ref('candles') }}
group by market_ticker, interval_minutes, period_end
having count(*) > 1
union all
select 'fixture_market', concat_ws('|', fixture_id, market_ticker)
from {{ ref('fixture_markets') }}
group by fixture_id, market_ticker
having count(*) > 1
