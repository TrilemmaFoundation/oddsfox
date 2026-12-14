-- Each candidate row points at a measured period of its trade's fee type, and no trade lists a
-- period twice.
select c.trade_id, c.period_id
from {{ ref('trade_fee_candidates') }} c
left join {{ ref('fee_periods') }} p on p.period_id = c.period_id
left join {{ ref('trades') }} t on t.trade_id = c.trade_id
left join {{ ref('markets') }} m on m.condition_id = t.condition_id
where p.period_id is null or p.fee_type <> m.fee_type
union all
select trade_id, period_id
from {{ ref('trade_fee_candidates') }}
group by trade_id, period_id
having count(*) > 1
