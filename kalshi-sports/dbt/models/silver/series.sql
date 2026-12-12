select
    entity_id as series_ticker,
    json_extract_string(payload, '$.title') as title,
    json_extract_string(payload, '$.category') as category,
    json_extract(payload, '$.tags') as tags,
    json_extract_string(payload, '$.fee_type') as fee_type,
    json_extract_string(payload, '$.fee_multiplier')::decimal(18, 4) as fee_multiplier
from {{ source('bronze', 'series') }}
where {{ committed_catalog() }}
{% if is_pilot() %}
  and entity_id in (
      select series_ticker from {{ source('ops', 'event_scope') }}
      where event_ticker in ({{ pilot_events() }})
  )
{% endif %}
qualify row_number() over (partition by entity_id order by captured_at desc) = 1
