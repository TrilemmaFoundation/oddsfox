-- For each market, the contracts in silver.trades equal the sum of the same taker file's rows.
with file_totals as (
    select condition_id, sum(size) as contracts from {{ source('raw', 'trades') }} group by 1
), silver_totals as (
    select condition_id, sum(contracts) as contracts from {{ ref('trades') }} group by 1
)
select f.condition_id, f.contracts as file_contracts, coalesce(s.contracts, 0) as silver_contracts
from file_totals f
left join silver_totals s using (condition_id)
where abs(f.contracts - coalesce(s.contracts, 0)) > 0.000001
