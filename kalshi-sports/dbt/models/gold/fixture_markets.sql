select
    f.*, l.is_moneyline, m.market_ticker, m.event_ticker, m.series_ticker, m.yes_option,
    m.kalshi_result, m.settlement_value_dollars
from {{ ref('fixture_events') }} l
join {{ ref('fixtures') }} f using (fixture_id)
join {{ ref('markets') }} m using (event_ticker)
