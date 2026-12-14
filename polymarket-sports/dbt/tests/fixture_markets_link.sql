-- Every fixture market belongs to a linked FIFA fixture, or its team and kickoff splits would be missing.
select m.condition_id
from {{ ref('markets') }} m
left join {{ ref('fixtures') }} f on f.match_number = m.match_number
where m.scope = 'fixture' and f.fixture_id is null
