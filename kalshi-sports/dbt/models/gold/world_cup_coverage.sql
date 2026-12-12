with coverage as (
    select market_ticker,
        count(*) as planned_windows,
        count(*) filter (where status = 'complete') as loaded_windows,
        count(*) filter (where status = 'empty') as empty_windows,
        count(*) filter (where status = 'gap') as reviewed_gap_windows,
        count(*) filter (where status in ('pending', 'failed')) as unresolved_windows
    from {{ ref('fetch_coverage') }}
    group by market_ticker
), fixture_scope as (
    select f.fixture_id, f.match_number, e.event_ticker, e.series_ticker,
           e.discovery_status, e.discovery_reason
    from {{ ref('fixtures') }} f
    {% if is_pilot() %}
    left join {{ ref('fixture_events') }} l using (fixture_id)
    {% else %}
    left join {{ source('ops', 'fixture_links') }} l using (fixture_id)
    {% endif %}
    left join {{ ref('events') }} e using (event_ticker)
    union all
    select null, null, event_ticker, series_ticker, discovery_status, discovery_reason
    from {{ ref('events') }} e
    where e.scope = 'tournament' and e.discovery_status in ('included', 'gap')
)
select s.*, m.market_ticker,
    coalesce(c.planned_windows, 0) as planned_windows,
    coalesce(c.loaded_windows, 0) as loaded_windows,
    coalesce(c.empty_windows, 0) as empty_windows,
    coalesce(c.reviewed_gap_windows, 0) as reviewed_gap_windows,
    coalesce(c.unresolved_windows, 0) as unresolved_windows
from fixture_scope s
left join {{ ref('markets') }} m using (event_ticker)
left join coverage c using (market_ticker)
