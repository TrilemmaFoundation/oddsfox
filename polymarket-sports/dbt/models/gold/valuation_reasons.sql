{{ config(materialized='table') }}

{# One row per silver trade: 'valued' when trade_pnl values it, else the first failing reason. Each
   reason is its own predicate, so a trade that trade_pnl drops is found here, not by subtraction. #}
select
    t.trade_id,
    case when tok.token_id is null then 'no_token_match'
         when m.uma_status is distinct from 'resolved' then 'unresolved'
         when m.fee_type is null
              or m.fee_type not in (select fee_type from {{ ref('fee_periods') }}) then 'no_fee_period'
         when not exists (
              select 1 from {{ ref('trade_fee_candidates') }} c where c.trade_id = t.trade_id
         ) then 'before_first_fee_period'
         else 'valued' end as reason
from {{ ref('trades') }} t
left join {{ ref('markets') }} m on m.condition_id = t.condition_id
left join {{ ref('market_tokens') }} tok
  on tok.condition_id = t.condition_id and tok.token_id = t.token_id
