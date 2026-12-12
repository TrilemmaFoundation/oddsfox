select
    entity_id as fixture_id,
    json_extract_string(payload, '$.match_number')::integer as match_number,
    json_extract_string(payload, '$.kickoff_utc')::timestamptz as kickoff_utc,
    json_extract_string(payload, '$.stage') as stage,
    nullif(json_extract_string(payload, '$.group_name'), '') as group_name,
    json_extract_string(payload, '$.home_code') as home_code,
    json_extract_string(payload, '$.away_code') as away_code,
    json_extract_string(payload, '$.home_team') as home_team,
    json_extract_string(payload, '$.away_team') as away_team,
    json_extract_string(payload, '$.home_goals')::integer as fifa_home_goals,
    json_extract_string(payload, '$.away_goals')::integer as fifa_away_goals,
    nullif(json_extract_string(payload, '$.home_penalties'), '')::integer as fifa_home_penalties,
    nullif(json_extract_string(payload, '$.away_penalties'), '')::integer as fifa_away_penalties,
    nullif(json_extract_string(payload, '$.result_resolution'), '') as fifa_result_resolution,
    json_extract_string(payload, '$.venue') as venue,
    json_extract_string(payload, '$.source_url') as source_url,
    nullif(json_extract_string(payload, '$.result_detail_source_url'), '') as result_detail_source_url
from {{ source('bronze', 'fixtures') }}
where {{ committed_catalog() }}
{% if is_pilot() %}
  and entity_id in (
      select fixture_id from {{ source('ops', 'fixture_links') }}
      where event_ticker in ({{ pilot_events() }})
  )
{% endif %}
qualify row_number() over (partition by entity_id order by captured_at desc) = 1
