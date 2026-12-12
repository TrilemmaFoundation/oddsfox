{% set paths = ['$.end_period_ts'] %}
{% set price_fields = [] %}
{% for field in ('price', 'yes_bid', 'yes_ask') %}
    {% for component in ('open', 'high', 'low', 'close') %}
        {% do price_fields.append(field ~ '_' ~ component) %}
        {% do paths.extend(['$.' ~ field ~ '.' ~ component ~ '_dollars', '$.' ~ field ~ '.' ~ component]) %}
    {% endfor %}
{% endfor %}
{% do paths.extend(['$.volume_fp', '$.volume', '$.open_interest_fp', '$.open_interest']) %}

with canonical as (
    select b.ticker, b.payload, b.endpoint
    from {{ bronze_history('candles') }} b
    {% if is_pilot() %}
    where exists (
        select 1 from ({{ pilot_windows() }}) w
        where w.dataset = 'candles' and w.ticker = b.ticker and w.work_key = b.work_key
          and json_extract_string(b.payload, '$.end_period_ts')::bigint > w.start_ts
          and json_extract_string(b.payload, '$.end_period_ts')::bigint <= w.end_ts
    )
    {% endif %}
    qualify row_number() over (partition by b.entity_id order by
        starts_with(b.endpoint, '/historical/') desc, b.captured_at desc) = 1
), projected as (
    select c.ticker, c.endpoint, json_extract_string(c.payload, [
        {% for path in paths %}'{{ path }}'{% if not loop.last %}, {% endif %}{% endfor %}
    ]) as fields
    from canonical c
    join {{ ref('markets') }} m on c.ticker = m.market_ticker
)
select
    ticker as market_ticker,
    1 as interval_minutes,
    to_timestamp(fields[1]::bigint) as period_end,
    {% for field in price_fields %}
    coalesce(fields[{{ 2 * loop.index }}], fields[{{ 2 * loop.index + 1 }}])::decimal(18, 4) as {{ field }},
    {% endfor %}
    coalesce(fields[{{ paths | length - 3 }}], fields[{{ paths | length - 2 }}])::decimal(24, 2) as volume,
    coalesce(fields[{{ paths | length - 1 }}], fields[{{ paths | length }}])::decimal(24, 2) as open_interest,
    endpoint
from projected
