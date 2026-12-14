-- One row per outcome token. settlement_value is the token's outcomePrices entry, which is its payout per share.
select
    t.condition_id,
    t.token_id,
    t.outcome_index,
    cast(t.outcome_price as decimal(18, 6)) as settlement_value
from {{ source('raw', 'gamma_tokens') }} t
join {{ ref('markets') }} m on m.condition_id = t.condition_id
