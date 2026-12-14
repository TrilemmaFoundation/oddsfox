{# Return by trade size. Errors are clustered on match or event: trades in one cluster settle on the same match or event, so they are correlated. One row per size bucket; the trade-level correlations and cluster count repeat on every row. Net is taker_pnl less the low fee, the same as taker_pnl_after_fees_high in Kalshi editions. #}
with trades as (
    select p.size_bucket, p.price_bucket, p.is_losing,
           cast(p.taker_cost as double) as cost,
           cast(p.taker_pnl - p.taker_fee_low as double) as net,
           case when p.match_number is not null then 'm' || cast(p.match_number as varchar)
                else p.event_slug end as cluster
    from {{ ref('trade_pnl') }} p
    where p.taker_cost > 0
), cells as (
    select size_bucket, price_bucket, cluster, sum(cost) as cost, sum(net) as net
    from trades group by 1, 2, 3
), size_clusters as (
    select size_bucket, cluster, sum(cost) as cost, sum(net) as net
    from cells group by 1, 2
), price_returns as (
    select price_bucket, sum(net) / sum(cost) as ret from cells group by 1
), price_mix as (
    select c.size_bucket, sum(c.cost * pr.ret) / sum(c.cost) as price_mix_return
    from cells c join price_returns pr on pr.price_bucket = c.price_bucket
    group by 1
), sizes as (
    select bucket, label, sort from {{ ref('loss_by_segment') }} where dimension = 'size_bucket'
), size_sets as (
    -- A bucket's own set is itself. Its over set is itself and every larger bucket.
    select t.bucket as target, 'own' as kind, m.bucket as member
    from sizes t join sizes m on m.sort = t.sort
    union all
    select t.bucket, 'over', m.bucket
    from sizes t join sizes m on m.sort >= t.sort
), set_clusters as (
    select s.target, s.kind, c.cluster, sum(c.cost) as cost, sum(c.net) as net
    from size_sets s join size_clusters c on c.size_bucket = s.member
    group by 1, 2, 3
), set_totals as (
    select target, kind, count(*) as clusters, sum(cost) as cost, sum(net) / sum(cost) as ret
    from set_clusters group by 1, 2
), set_stats as (
    -- Linearised cluster-robust standard error of a ratio. Null below two clusters.
    select t.target, t.kind, t.clusters, t.cost, t.ret,
           sqrt(t.clusters / nullif(t.clusters - 1.0, 0)
                * sum(power(c.net - t.ret * c.cost, 2))) / t.cost as std_error
    from set_totals t join set_clusters c on c.target = t.target and c.kind = t.kind
    group by t.target, t.kind, t.clusters, t.cost, t.ret
), cut_clusters as (
    -- Each bucket as a cutoff: every cluster's sums at or above it (over) and below it (under).
    select t.bucket as target, c.cluster,
           coalesce(sum(c.cost) filter (where m.sort >= t.sort), 0) as over_cost,
           coalesce(sum(c.net) filter (where m.sort >= t.sort), 0) as over_net,
           coalesce(sum(c.cost) filter (where m.sort < t.sort), 0) as under_cost,
           coalesce(sum(c.net) filter (where m.sort < t.sort), 0) as under_net
    from sizes t cross join size_clusters c join sizes m on m.bucket = c.size_bucket
    group by 1, 2
), cut_totals as (
    select target, count(*) as clusters, sum(over_cost) as over_cost, sum(under_cost) as under_cost,
           sum(over_net) / nullif(sum(over_cost), 0) as over_ret,
           sum(under_net) / nullif(sum(under_cost), 0) as under_ret
    from cut_clusters group by 1
), gaps as (
    -- Over return minus under return. Both use the same clusters, so the error is of the difference
    -- of the two linearised ratios. Null for the smallest bucket, which has nothing under it.
    select t.target, t.under_ret, t.over_ret - t.under_ret as gap,
           sqrt(t.clusters / nullif(t.clusters - 1.0, 0)
                * sum(power((c.over_net - t.over_ret * c.over_cost) / nullif(t.over_cost, 0)
                            - (c.under_net - t.under_ret * c.under_cost) / nullif(t.under_cost, 0), 2))
           ) as gap_std_error
    from cut_totals t join cut_clusters c on c.target = t.target
    group by t.target, t.clusters, t.over_ret, t.under_ret, t.over_cost, t.under_cost
), results as (
    select s.bucket, s.label, s.sort,
           own.clusters, own.ret, own.std_error, pm.price_mix_return,
           wide.clusters as over_clusters, wide.ret as over_ret, wide.std_error as over_std_error,
           g.under_ret, g.gap, g.gap_std_error
    from sizes s
    join set_stats own on own.target = s.bucket and own.kind = 'own'
    join set_stats wide on wide.target = s.bucket and wide.kind = 'over'
    join price_mix pm on pm.size_bucket = s.bucket
    join gaps g on g.target = s.bucket
), totals as (
    -- DuckDB returns NaN, not NULL, for a constant or single-row input.
    select (select count(distinct cluster) from size_clusters) as total_clusters,
           nullif(corr(net / cost, log10(cost)), 'NaN'::double) as corr_size_return,
           nullif(corr(case when is_losing then 0 else 1 end, log10(cost)), 'NaN'::double)
               as corr_size_win
    from trades
), bucket_rank as (
    select nullif(corr(sort_rank, return_rank), 'NaN'::double) as corr_bucket_rank
    from (
        select rank() over (order by sort) as sort_rank, rank() over (order by ret) as return_rank
        from results
    )
)
select r.bucket, r.label, r.sort,
       r.clusters, r.ret as return, r.std_error, r.price_mix_return,
       r.over_clusters, r.over_ret as over_return, r.over_std_error,
       r.under_ret as under_return, r.gap, r.gap_std_error,
       t.total_clusters, t.corr_size_return, t.corr_size_win, b.corr_bucket_rank
from results r cross join totals t cross join bucket_rank b
order by r.sort
