{# Measures from trade_pnl rows. Shares stay unrounded here; the export rounds them. #}
{% macro loss_measures() -%}
    count(*) as trades,
    sum(contracts) as contracts,
    sum(taker_cost) as taker_cost,
    sum(taker_payout) as taker_payout,
    sum(taker_pnl) as taker_pnl,
    sum(maker_pnl) as maker_pnl,
    count(*) filter (where is_losing) as losing_trades,
    count(*) filter (where is_losing) / nullif(count(*), 0) as losing_trade_share,
    sum(contracts) filter (where is_losing) / nullif(sum(contracts), 0) as losing_contract_share,
    sum(taker_cost) filter (where is_losing) / nullif(sum(taker_cost), 0) as losing_cost_share,
    sum(taker_fee_low) as taker_fees_low,
    sum(taker_fee_high) as taker_fees_high,
    sum(maker_fee_low) as maker_fees_low,
    sum(maker_fee_high) as maker_fees_high,
    sum(taker_pnl) - sum(taker_fee_high) as taker_pnl_after_fees_low,
    sum(taker_pnl) - sum(taker_fee_low) as taker_pnl_after_fees_high,
    sum(maker_pnl) - sum(maker_fee_high) as maker_pnl_after_fees_low,
    sum(maker_pnl) - sum(maker_fee_low) as maker_pnl_after_fees_high
{%- endmacro %}
