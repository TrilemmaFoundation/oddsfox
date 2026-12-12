{% macro price_rollup(grain) %}
{% set daily = grain == 'day' %}
{% set observation = 'bucket_start' if daily else 'period_end' %}
select
    market_ticker,
    date_trunc('{{ grain }}', {{ observation }}{% if not daily %} - interval '1 minute'{% endif %}) as bucket_start,
    first(price_open order by {{ observation }}) filter (where price_open is not null) as price_open,
    max(price_high) as price_high,
    min(price_low) as price_low,
    last(price_close order by {{ observation }}) filter (where price_close is not null) as price_close,
    sum(volume) as volume,
    last(open_interest order by {{ observation }}) filter (where open_interest is not null) as open_interest,
    {% if daily %}sum(observed_minutes)::bigint{% else %}count(*){% endif %} as observed_minutes
from {{ ref('market_price_hourly') if daily else ref('candles') }}
group by 1, 2
{% endmacro %}
