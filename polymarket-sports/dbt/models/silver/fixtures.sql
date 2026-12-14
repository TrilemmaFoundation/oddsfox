select
    fixture_id,
    match_number,
    cast(kickoff_utc as timestamptz) as kickoff_utc,
    stage,
    home_code,
    away_code,
    home_team,
    away_team
from {{ source('raw', 'fixtures') }}
