-- One row per size. The smallest size's "over" set is every trade, so its return is the summary's.
-- Each gap is the two returns it compares, and the smallest size has nothing under it.
-- The net is taker_pnl less the low fee, which is taker_pnl_after_fees_high (the Kalshi convention).
with stats as (
    select * from {{ ref('loss_size_stats') }}
), sizes as (
    select count(*) as n from {{ ref('loss_by_segment') }} where dimension = 'size_bucket'
)
select 'row count differs from the size buckets' as problem
from sizes where n <> (select count(*) from stats)
union all
select 'smallest over_return differs from the summary return'
from stats s cross join {{ ref('loss_summary') }} t
where s.sort = (select min(sort) from stats)
  and abs(s.over_return - t.taker_pnl_after_fees_high / t.taker_cost) > 1e-6
union all
select 'gap differs from over_return - under_return'
from stats where abs(gap - (over_return - under_return)) > 1e-9
union all
select 'gap on the smallest size'
from stats where sort = (select min(sort) from stats) and (gap is not null or under_return is not null)
union all
select 'negative standard error'
from stats where std_error < 0 or over_std_error < 0 or gap_std_error < 0
