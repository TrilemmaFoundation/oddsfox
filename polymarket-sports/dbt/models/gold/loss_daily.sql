with daily as (
    select trade_date as date, count(*) as trades, sum(taker_cost) as taker_cost,
           sum(taker_pnl) as taker_pnl,
           sum(taker_fee_low) as taker_fees_low, sum(taker_fee_high) as taker_fees_high
    from {{ ref('trade_pnl') }}
    group by 1
)
select
    date, trades, taker_cost, taker_pnl, taker_fees_low, taker_fees_high,
    sum(taker_pnl) over (order by date) as cum_taker_pnl,
    sum(taker_fees_low) over (order by date) as cum_taker_fees_low,
    sum(taker_fees_high) over (order by date) as cum_taker_fees_high
from daily
order by date
