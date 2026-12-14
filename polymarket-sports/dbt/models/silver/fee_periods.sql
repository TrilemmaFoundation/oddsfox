-- Measured fee periods from data_reference/polymarket_fee_periods.json (validated when loaded).
-- period_id is unique per period and is the key of the candidate rows (gold.trade_fee_candidates).
-- Null neg_risk, side and cohort bounds match every fill; a null effective_until never ends.
select
    row_number() over () as period_id,
    fee_type,
    exchange,
    cast(rate as decimal(18, 6)) as rate,
    cast(exponent as decimal(18, 6)) as exponent,
    cast(effective_at as timestamptz) as effective_at,
    cast(effective_by as timestamptz) as effective_by,
    cast(effective_until as timestamptz) as effective_until,
    cast(neg_risk as boolean) as neg_risk,
    side,
    cast(market_created_from as timestamptz) as market_created_from,
    cast(market_created_before as timestamptz) as market_created_before,
    coalesce(base, 'p(1-p)') as base,
    cast(fee_in_shares as boolean) as fee_in_shares
from {{ source('raw', 'fee_periods') }}
