-- One row per in-scope condition. download_status compares the trade feed with Gamma's volume:
-- matched (within 0.01%), volume_mismatch, no_reported_volume (Gamma has no volume key) or none
-- (no trade file). feed_contracts is the sum of the file rows. neg_risk is Gamma's negRisk flag and
-- created_at its createdAt (the fee cohort).
select
    m.condition_id,
    m.market_slug,
    m.event_slug,
    s.scope,
    s.match_number,
    m.sports_market_type,
    case when s.scope = 'tournament' then 'future'
         when m.sports_market_type = 'moneyline' then 'moneyline'
         else 'match_prop' end as market_class,
    case when s.scope = 'tournament' then m.event_slug else m.sports_market_type end as series,
    case when s.scope = 'tournament' then e.title
         else upper(left(replace(replace(m.sports_market_type, 'soccer_', ''), '_', ' '), 1))
              || substr(replace(replace(m.sports_market_type, 'soccer_', ''), '_', ' '), 2)
    end as series_label,
    m.team_code,
    m.fee_type,
    m.uma_status,
    cast(m.reported_volume as decimal(24, 6)) as reported_volume,
    coalesce(fd.feed_contracts, 0) as feed_contracts,
    m.neg_risk,
    cast(m.created_at as timestamptz) as created_at,
    -- No volume key is disclosed first, so a market with neither a file nor a volume is still counted.
    case when m.reported_volume is null then 'no_reported_volume'
         when f.condition_id is null then 'none'
         when cast(m.reported_volume as decimal(24, 6)) = 0
              then case when coalesce(fd.feed_rows, 0) = 0 then 'matched' else 'volume_mismatch' end
         when abs(coalesce(fd.feed_contracts, 0) / cast(m.reported_volume as decimal(24, 6)) - 1)
              <= 0.0001 then 'matched'
         else 'volume_mismatch'
    end as download_status
from {{ source('raw', 'gamma_markets') }} m
join {{ source('raw', 'scope') }} s on s.event_slug = m.event_slug and s.status = 'included'
left join {{ source('raw', 'gamma_events') }} e on e.slug = m.event_slug
left join {{ source('raw', 'trade_files') }} f on f.condition_id = m.condition_id
left join (
    select condition_id, count(*) as feed_rows, sum(size) as feed_contracts
    from {{ source('raw', 'trades') }}
    group by 1
) fd on fd.condition_id = m.condition_id
