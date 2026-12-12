-- Every moneyline market must name a fixture team, or the Tie market, so team segments are complete.
select m.market_ticker, m.yes_team_name
from (
    select m.market_ticker, m.yes_option, {{ yes_team('m.yes_option') }} as yes_team_name,
           f.home_team, f.away_team
    from {{ ref('markets') }} m
    join {{ ref('fixture_events') }} l on l.event_ticker = m.event_ticker and l.is_moneyline
    join {{ ref('fixtures') }} f on f.fixture_id = l.fixture_id
) m
where m.yes_team_name is distinct from 'Tie'
  and m.yes_team_name is distinct from m.home_team
  and m.yes_team_name is distinct from m.away_team
