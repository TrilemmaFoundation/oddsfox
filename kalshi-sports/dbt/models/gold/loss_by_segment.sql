{# One scan of trade_pnl. Each grouping set is one dimension; labels come from small lookups. #}
with trades as (
    select market_class, stage, phase, price_bucket, size_bucket, series_ticker, team_code,
           match_number, cast(match_number as varchar) as match_key,
           contracts, taker_cost, taker_payout, taker_pnl, maker_pnl, is_losing,
           taker_fee_low, taker_fee_high, maker_fee_low, maker_fee_high
    from {{ ref('trade_pnl') }}
), grouped as (
    select
        case when grouping(market_class) = 0 then 'market_class'
             when grouping(stage) = 0 then 'stage'
             when grouping(phase) = 0 then 'phase'
             when grouping(price_bucket) = 0 then 'price_bucket'
             when grouping(size_bucket) = 0 then 'size_bucket'
             when grouping(series_ticker) = 0 then 'series'
             when grouping(match_key) = 0 then 'match'
             else 'team' end as dimension,
        coalesce(market_class, stage, phase, price_bucket, size_bucket, series_ticker,
                 match_key, team_code) as bucket,
        min(match_number) as first_match,
        {{ loss_measures() }}
    from trades
    group by grouping sets (
        (market_class), (stage), (phase), (price_bucket), (size_bucket),
        (series_ticker), (match_key), (team_code)
    )
), kept as (
    select * from grouped where bucket is not null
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
        when 'series' then s.title
        when 'match' then m.label
        when 'team' then t.name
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
        else r.loss_rank
    end as sort,
    r.trades, r.contracts, r.taker_cost, r.taker_payout, r.taker_pnl, r.maker_pnl,
    r.losing_trades, r.losing_trade_share, r.losing_contract_share, r.losing_cost_share,
    r.taker_fees_low, r.taker_fees_high, r.maker_fees_low, r.maker_fees_high,
    r.taker_pnl_after_fees_low, r.taker_pnl_after_fees_high,
    r.maker_pnl_after_fees_low, r.maker_pnl_after_fees_high
from ranked r
left join {{ ref('series') }} s on r.dimension = 'series' and s.series_ticker = r.bucket
left join match_labels m on r.dimension = 'match' and m.match_key = r.bucket
left join team_names t on r.dimension = 'team' and t.team_code = r.bucket
