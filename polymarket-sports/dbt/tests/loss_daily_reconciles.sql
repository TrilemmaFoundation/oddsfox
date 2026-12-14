-- Daily rows are grouped by UTC trade date, so they must add up to loss_summary.
{% set measures = ['trades', 'taker_cost', 'taker_pnl', 'taker_fees_low', 'taker_fees_high'] %}
with daily as (
    select {% for m in measures %}sum({{ m }}) as {{ m }}{% if not loop.last %}, {% endif %}{% endfor %}
    from {{ ref('loss_daily') }}
)
{% for m in measures %}
select '{{ m }}' as measure, d.{{ m }} as daily_total, t.{{ m }} as summary_total
from daily d cross join {{ ref('loss_summary') }} t
where coalesce(d.{{ m }}, 0) <> coalesce(t.{{ m }}, 0)
{% if not loop.last %}union all
{% endif %}
{% endfor %}
