-- Taker fills of in-scope markets with a trade file, including volume mismatches (disclosed in the
-- edition). One row per taker order.
-- taker_wallet is an address: it stays in this warehouse and never reaches an edition.
select
    row_number() over () as trade_id,
    t.condition_id,
    t.token_id,
    t.side,
    t.size as contracts,
    t.price,
    to_timestamp(t."timestamp") as traded_at,
    t.proxy_wallet as taker_wallet
from {{ source('raw', 'trades') }} t
join {{ ref('markets') }} m on m.condition_id = t.condition_id and m.download_status <> 'none'
