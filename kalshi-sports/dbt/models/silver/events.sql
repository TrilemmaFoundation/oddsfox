with latest as (
    select entity_id, payload
    from {{ source('bronze', 'events') }}
    where {{ committed_catalog() }}
    qualify row_number() over (partition by entity_id order by captured_at desc) = 1
)
select
    e.event_ticker,
    e.series_ticker,
    s.title as series_title,
    json_extract_string(l.payload, '$.title') as title,
    json_extract_string(l.payload, '$.product_metadata.competition') as competition,
    json_extract_string(l.payload, '$.product_metadata.competition_scope') as competition_scope,
    e.status as discovery_status,
    e.scope,
    e.reason as discovery_reason
from {{ source('ops', 'event_scope') }} e
left join latest l on l.entity_id = e.event_ticker
left join {{ ref('series') }} s on s.series_ticker = e.series_ticker
{% if is_pilot() %}
where e.event_ticker in ({{ pilot_events() }})
{% endif %}
