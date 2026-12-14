{# One scan of trade_pnl. Each grouping set is one dimension; labels come from small lookups. Series buckets under 10 trades fold into `other`, and that row is dropped if it is still under 10. Match and team buckets under 10 trades are dropped, not folded: `other` would mix unrelated matches and teams. #}
with trades as (
    select market_class, stage, phase, price_bucket, size_bucket, series, team_code,
           match_number, cast(match_number as varchar) as match_key,
           contracts, taker_cost, taker_payout, taker_pnl, maker_pnl, is_losing,
           taker_fee_low, taker_fee_high, maker_fee_low, maker_fee_high
    from {{ ref('trade_pnl') }}
), small_keys as (
    select 'series' as dimension, series as key from trades group by 2 having count(*) < 10
    union all
    select 'match', match_key from trades group by 2 having count(*) < 10
    union all
    select 'team', team_code from trades where team_code is not null group by 2 having count(*) < 10
), folded as (
    select t.*,
        case when t.series in (select key from small_keys where dimension = 'series') then 'other'
             else t.series end as series_bucket,
        case when t.match_key in (select key from small_keys where dimension = 'match') then null
             else t.match_key end as match_bucket,
        case when t.team_code in (select key from small_keys where dimension = 'team') then null
             else t.team_code end as team_bucket
    from trades t
), grouped as (
    select
        case when grouping(market_class) = 0 then 'market_class'
             when grouping(stage) = 0 then 'stage'
             when grouping(phase) = 0 then 'phase'
             when grouping(price_bucket) = 0 then 'price_bucket'
             when grouping(size_bucket) = 0 then 'size_bucket'
             when grouping(series_bucket) = 0 then 'series'
             when grouping(match_bucket) = 0 then 'match'
             else 'team' end as dimension,
        coalesce(market_class, stage, phase, price_bucket, size_bucket, series_bucket,
                 match_bucket, team_bucket) as bucket,
        min(match_number) as first_match,
        {{ loss_measures() }}
    from folded
    group by grouping sets (
        (market_class), (stage), (phase), (price_bucket), (size_bucket),
        (series_bucket), (match_bucket), (team_bucket)
    )
), kept as (
    -- A null bucket is a dropped key; a folded series `other` under 10 trades is dropped too.
    select * from grouped
    where bucket is not null
      and not (dimension = 'series' and bucket = 'other' and trades < 10)
), ranked as (
    select *,
        row_number() over (partition by dimension order by taker_pnl, bucket) as loss_rank,
        row_number() over (partition by dimension order by bucket) as bucket_rank
    from kept
), match_labels as (
    select cast(match_number as varchar) as match_key, home_team || ' v ' || away_team as label
    from {{ ref('fixtures') }}
), team_names as (
    select code as team_code, min(name) as name
    from (
        select home_code as code, home_team as name from {{ ref('fixtures') }}
        union all
        select away_code, away_team from {{ ref('fixtures') }}
    )
    group by code
), series_labels as (
    select series, min(series_label) as label from {{ ref('markets') }} group by series
)
select
    r.dimension,
    r.bucket,
    case r.dimension
        when 'market_class' then case r.bucket when 'moneyline' then 'Moneyline'
            when 'match_prop' then 'Match prop' when 'future' then 'Future' end
        when 'stage' then r.bucket
        when 'phase' then case r.bucket when 'future' then 'Future'
            when 'pre_match' then 'Pre-match' when 'in_play' then 'In play' end
        when 'price_bucket' then r.bucket || ' cents'
        when 'size_bucket' then case r.bucket
            when 'lt_10' then 'Under $10' when '10_100' then '$10 to $100'
            when '100_1k' then '$100 to $1,000' when '1k_10k' then '$1,000 to $10,000'
            when '10k_25k' then '$10,000 to $25,000' when '25k_50k' then '$25,000 to $50,000'
            when '50k_100k' then '$50,000 to $100,000' when 'ge_100k' then '$100,000 and over' end
        when 'series' then coalesce(s.label, 'Other')
        when 'match' then coalesce(m.label, 'Other')
        when 'team' then coalesce(t.name, 'Other')
    end as label,
    case r.dimension
        when 'market_class' then case r.bucket when 'moneyline' then 1
            when 'match_prop' then 2 when 'future' then 3 end
        when 'stage' then coalesce(r.first_match, 999)
        when 'phase' then case r.bucket when 'future' then 1 when 'pre_match' then 2
            when 'in_play' then 3 end
        when 'price_bucket' then r.bucket_rank
        when 'size_bucket' then case r.bucket when 'lt_10' then 1 when '10_100' then 2
            when '100_1k' then 3 when '1k_10k' then 4 when '10k_25k' then 5
            when '25k_50k' then 6 when '50k_100k' then 7 when 'ge_100k' then 8 end
        when 'series' then case when r.bucket = 'other' then 1000000 else r.loss_rank end
        when 'match' then case when r.bucket = 'other' then 1000000 else r.loss_rank end
        when 'team' then case when r.bucket = 'other' then 1000000 else r.loss_rank end
    end as sort,
    r.trades, r.contracts, r.taker_cost, r.taker_payout, r.taker_pnl, r.maker_pnl,
    r.losing_trades, r.losing_trade_share, r.losing_contract_share, r.losing_cost_share,
    r.taker_fees_low, r.taker_fees_high, r.maker_fees_low, r.maker_fees_high,
    r.taker_pnl_after_fees_low, r.taker_pnl_after_fees_high,
    r.maker_pnl_after_fees_low, r.maker_pnl_after_fees_high
from ranked r
left join series_labels s on r.dimension = 'series' and s.series = r.bucket
left join match_labels m on r.dimension = 'match' and m.match_key = r.bucket
left join team_names t on r.dimension = 'team' and t.team_code = r.bucket
