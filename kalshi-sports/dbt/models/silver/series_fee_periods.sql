{# Effective-dated fee types. Before a series' first change it was taker-only (quadratic). #}
with changes as (
    select c.series_ticker, c.fee_type, c.fee_multiplier::decimal(18, 4) as fee_multiplier,
           c.effective_at::timestamptz as valid_from
    from (
        select unnest(changes) as c
        from read_json('{{ env_var("KALSHI_REFERENCE_DIR") }}/kalshi_fee_changes.json')
    )
), periods as (
    select series_ticker, valid_from, fee_type, fee_multiplier from changes
    union all
    select c.series_ticker, '-infinity'::timestamptz, 'quadratic', s.fee_multiplier
    from (select distinct series_ticker from changes) c
    join {{ ref('series') }} s on s.series_ticker = c.series_ticker
    union all
    select s.series_ticker, '-infinity'::timestamptz, s.fee_type, s.fee_multiplier
    from {{ ref('series') }} s
    where s.series_ticker not in (select series_ticker from changes)
)
select
    series_ticker, valid_from,
    coalesce(lead(valid_from) over (partition by series_ticker order by valid_from),
             'infinity'::timestamptz) as valid_to,
    fee_type, fee_multiplier
from periods
