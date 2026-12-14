-- Every silver trade's (condition_id, token_id) is a token of its market. A trade without a token
-- match would be excluded as no_token_match, and this test makes that visible as a failure.
select t.trade_id, t.condition_id, t.token_id
from {{ ref('trades') }} t
left join {{ ref('market_tokens') }} tok
  on tok.condition_id = t.condition_id and tok.token_id = t.token_id
where tok.token_id is null
