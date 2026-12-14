-- A valued market pays out exactly one dollar per share across its outcome tokens.
select condition_id, sum(settlement_value) as total_value
from {{ ref('market_tokens') }}
where condition_id in (select condition_id from {{ ref('trade_pnl') }})
group by condition_id
having sum(settlement_value) <> 1
