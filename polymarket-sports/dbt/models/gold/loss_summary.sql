{# One row. Coverage counts valued contracts of markets with a reported volume, against that volume. Volume mismatches and markets without a volume are disclosed beside it. #}
with trades as (
    select {{ loss_measures() }}
    from {{ ref('trade_pnl') }}
), markets as (
    select count(*) as markets, sum(reported_volume) as reported_contracts,
           count(*) filter (where download_status = 'volume_mismatch') as mismatch_markets,
           coalesce(sum(abs(feed_contracts - reported_volume))
                    filter (where download_status = 'volume_mismatch'), 0) as mismatch_abs_gap,
           coalesce(sum(feed_contracts - reported_volume)
                    filter (where download_status = 'volume_mismatch'), 0) as mismatch_net_gap,
           count(*) filter (where download_status = 'no_reported_volume') as no_reference_markets
    from {{ ref('markets') }}
), referenced as (
    select coalesce(sum(p.contracts), 0) as referenced_contracts
    from {{ ref('trade_pnl') }} p
    join {{ ref('markets') }} m using (condition_id)
    where m.reported_volume is not null
), no_reference as (
    select count(*) as no_reference_trades, coalesce(sum(p.contracts), 0) as no_reference_contracts
    from {{ ref('trade_pnl') }} p
    join {{ ref('markets') }} m using (condition_id)
    where m.download_status = 'no_reported_volume'
), span as (
    select min(traded_at) as first_trade_at, max(traded_at) as last_trade_at,
           count(distinct condition_id) as valued_markets
    from {{ ref('trade_pnl') }}
)
select
    t.*,
    m.markets, m.reported_contracts, r.referenced_contracts,
    r.referenced_contracts / nullif(m.reported_contracts, 0) as coverage_ratio,
    m.mismatch_markets, m.mismatch_abs_gap, m.mismatch_net_gap,
    coalesce(m.mismatch_abs_gap / nullif(m.reported_contracts, 0), 0) as mismatch_gap_ratio,
    m.no_reference_markets, n.no_reference_trades, n.no_reference_contracts,
    s.first_trade_at, s.last_trade_at, s.valued_markets
from trades t
cross join markets m
cross join referenced r
cross join no_reference n
cross join span s
