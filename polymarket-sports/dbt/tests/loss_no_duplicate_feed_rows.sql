-- The feed has no exact duplicate rows. A file loaded twice, or a page repeated, shows up here
-- before it can inflate contracts.
select transaction_hash, proxy_wallet, token_id, condition_id, side, size, price, "timestamp",
       outcome_index, count(*) as copies
from {{ source('raw', 'trades') }}
group by all
having count(*) > 1
