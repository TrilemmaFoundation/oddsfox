select l.event_ticker, l.fixture_id, l.is_moneyline
from {{ source('ops', 'fixture_links') }} l
join {{ ref('fixtures') }} f using (fixture_id)
join {{ ref('events') }} e using (event_ticker)
where e.discovery_status in ('included', 'gap')
