-- A .failed trade file is loaded only as a decided case: its market is a volume_mismatch or has no
-- reported volume. A failed file for a market whose feed matches Gamma would mean the decision is stale.
select f.condition_id, m.download_status
from {{ source('raw', 'trade_files') }} f
join {{ ref('markets') }} m on m.condition_id = f.condition_id
where f.status = 'failed'
  and m.download_status not in ('volume_mismatch', 'no_reported_volume')
