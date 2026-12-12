with canonical as (
    select b.entity_id, b.ticker, b.payload, b.endpoint
    from {{ bronze_history('trades') }} b
    {% if is_pilot() %}
    where exists (
        select 1 from ({{ pilot_windows() }}) w
        where w.dataset = 'trades' and w.ticker = b.ticker and w.work_key = b.work_key
          and json_extract_string(b.payload, '$.created_time')::timestamptz >= to_timestamp(w.start_ts)
          and json_extract_string(b.payload, '$.created_time')::timestamptz < to_timestamp(w.end_ts)
    )
    {% endif %}
    qualify row_number() over (partition by b.entity_id order by
        starts_with(b.endpoint, '/historical/') desc, b.captured_at desc) = 1
)
select
    c.entity_id as trade_id,
    c.ticker as market_ticker,
    json_extract_string(c.payload, '$.created_time')::timestamptz as traded_at,
    json_extract_string(c.payload, '$.yes_price_dollars')::decimal(18, 4) as yes_price_dollars,
    json_extract_string(c.payload, '$.no_price_dollars')::decimal(18, 4) as no_price_dollars,
    json_extract_string(c.payload, '$.count_fp')::decimal(24, 2) as contracts,
    coalesce(json_extract_string(c.payload, '$.taker_outcome_side'),
             json_extract_string(c.payload, '$.taker_side')) as taker_outcome_side,
    json_extract_string(c.payload, '$.is_block_trade')::boolean as is_block_trade,
    c.endpoint
from canonical c
join {{ ref('markets') }} m on c.ticker = m.market_ticker
