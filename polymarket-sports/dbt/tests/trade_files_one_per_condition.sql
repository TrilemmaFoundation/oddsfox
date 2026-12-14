-- One trade file per condition. Two files for one condition would load its fills twice.
select condition_id, count(*) as files
from {{ source('raw', 'trade_files') }}
group by condition_id
having count(*) > 1
