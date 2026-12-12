select
    work_key, dataset, ticker as market_ticker, endpoint,
    to_timestamp(start_ts) as start_utc, to_timestamp(end_ts) as end_utc,
    status, attempts, rows_loaded, detail, updated_at
from {{ source('ops', 'fetches') }}
where active and plan = '{{ env_var("KALSHI_REPORT_PLAN") }}'
