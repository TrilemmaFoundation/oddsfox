-- Full-coverage dimensions must add up to loss_summary. match, team and series are partial: their
-- dropped keys are not in the rows, and the series `other` row can be dropped too (see the synthetic tests).
{% set measures = ['trades', 'contracts', 'taker_cost', 'taker_payout', 'taker_pnl', 'maker_pnl',
    'losing_trades', 'taker_fees_low', 'taker_fees_high', 'maker_fees_low', 'maker_fees_high'] %}
with totals as (
    select * from {{ ref('loss_summary') }}
), segments as (
    select dimension, {% for m in measures %}sum({{ m }}) as {{ m }}{% if not loop.last %}, {% endif %}{% endfor %}
    from {{ ref('loss_by_segment') }}
    where dimension in ('market_class', 'stage', 'phase', 'price_bucket', 'size_bucket')
    group by dimension
)
{% for m in measures %}
select s.dimension, '{{ m }}' as measure, s.{{ m }} as segment_total, t.{{ m }} as summary_total
from segments s cross join totals t
where coalesce(s.{{ m }}, 0) <> coalesce(t.{{ m }}, 0)
{% if not loop.last %}union all
{% endif %}
{% endfor %}
