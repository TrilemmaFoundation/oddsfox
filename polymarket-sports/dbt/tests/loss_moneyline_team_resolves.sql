-- A moneyline market names a fixture team, or is the draw market, which has no team. Team codes come from the market slug.
select m.condition_id, m.market_slug
from {{ ref('markets') }} m
left join {{ ref('fixtures') }} f on f.match_number = m.match_number
where m.sports_market_type = 'moneyline'
  and (
      (m.team_code is null and m.market_slug not like '%-draw')
      or (m.team_code is not null and m.team_code not in (f.home_code, f.away_code))
  )
