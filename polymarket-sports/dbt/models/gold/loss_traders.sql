{# One row. A taker wallet is losing when its valued trades net to less than zero after the low fee, the Kalshi convention (taker_pnl_after_fees_high). Counts only. #}
with wallets as (
    select t.taker_wallet, p.taker_pnl, p.taker_fee_low
    from {{ ref('trade_pnl') }} p
    join {{ ref('trades') }} t using (trade_id)
), per_wallet as (
    select taker_wallet, sum(taker_pnl - taker_fee_low) as net_after_fees
    from wallets
    group by taker_wallet
)
select count(*) as taker_wallets,
       count(*) filter (where net_after_fees < 0) as losing_taker_wallets
from per_wallet
