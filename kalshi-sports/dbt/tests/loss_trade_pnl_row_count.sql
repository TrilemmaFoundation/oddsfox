-- trade_pnl must keep exactly one row per silver trade.
select pnl.trade_pnl_rows, t.silver_trade_rows
from (select count(*) as trade_pnl_rows from {{ ref('trade_pnl') }}) pnl
cross join (select count(*) as silver_trade_rows from {{ ref('trades') }}) t
where pnl.trade_pnl_rows <> t.silver_trade_rows
