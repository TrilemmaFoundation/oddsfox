{{ config(materialized='table') }}

{# The periods that may describe each trade's fee: fees.schedule_at, with the same rules. Per group
   (neg_risk, side, cohort) the latest period certainly in force and every later period that may
   have started. A trade with no row here has no fee period (before_first_fee_period). #}
with fills as (
    select t.trade_id, t.traded_at, t.side, m.fee_type, m.neg_risk, m.created_at
    from {{ ref('trades') }} t
    join {{ ref('markets') }} m on m.condition_id = t.condition_id
    where m.fee_type in (select fee_type from {{ ref('fee_periods') }})
), eligible as (
    select f.trade_id, f.traded_at, p.period_id, p.effective_at, p.effective_by,
           p.neg_risk as group_neg_risk, p.side as group_side,
           p.market_created_from as group_from, p.market_created_before as group_before
    from fills f
    join {{ ref('fee_periods') }} p on p.fee_type = f.fee_type
    where (p.neg_risk is null or f.neg_risk is null or p.neg_risk = f.neg_risk)
      and (p.side is null or f.side is null or p.side = f.side)
      and (p.market_created_from is null or f.created_at is null
           or f.created_at >= p.market_created_from)
      and (p.market_created_before is null or f.created_at is null
           or f.created_at < p.market_created_before)
      and p.effective_at <= f.traded_at
      and (p.effective_until is null or f.traded_at < p.effective_until)
), certain_from as (
    select trade_id, group_neg_risk, group_side, group_from, group_before,
           max(effective_at) as from_at
    from eligible
    where effective_by <= traded_at
    group by all
)
select e.trade_id, e.period_id
from eligible e
left join certain_from c
  on c.trade_id = e.trade_id
 and c.group_neg_risk is not distinct from e.group_neg_risk
 and c.group_side is not distinct from e.group_side
 and c.group_from is not distinct from e.group_from
 and c.group_before is not distinct from e.group_before
where c.from_at is null or e.effective_at >= c.from_at
