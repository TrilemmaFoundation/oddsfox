with latest as (
    select entity_id, payload, endpoint, captured_at
    from {{ source('bronze', 'markets') }}
    where {{ committed_catalog() }}
    {% if is_pilot() %}
      and ticker in (select ticker from ({{ pilot_windows() }}) w)
    {% endif %}
    qualify row_number() over (partition by entity_id order by
        json_extract_string(payload, '$.updated_time')::timestamptz desc nulls last,
        captured_at desc, endpoint desc) = 1
)
select
    l.entity_id as market_ticker,
    e.event_ticker,
    e.series_ticker,
    e.scope,
    json_extract_string(l.payload, '$.title') as title,
    json_extract_string(l.payload, '$.yes_sub_title') as yes_option,
    json_extract_string(l.payload, '$.market_type') as market_type,
    json_extract_string(l.payload, '$.status') as market_status,
    nullif(json_extract_string(l.payload, '$.result'), '') as kalshi_result,
    json_extract_string(l.payload, '$.settlement_value_dollars')::decimal(18, 4) as settlement_value_dollars,
    json_extract_string(l.payload, '$.volume_fp')::decimal(24, 2) as reported_contract_volume,
    json_extract_string(l.payload, '$.created_time')::timestamptz as created_at,
    json_extract_string(l.payload, '$.open_time')::timestamptz as opened_at,
    json_extract_string(l.payload, '$.close_time')::timestamptz as closed_at,
    json_extract_string(l.payload, '$.settlement_ts')::timestamptz as settled_at,
    json_extract_string(l.payload, '$.rules_primary') as rules_primary,
    json_extract(l.payload, '$.custom_strike') as custom_strike,
    l.endpoint as catalog_endpoint
from latest l
join {{ ref('events') }} e on e.event_ticker = json_extract_string(l.payload, '$.event_ticker')
where e.discovery_status = 'included'
