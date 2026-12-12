{# Estimated fee for one fill. Rounded rounds up to the cent per fill. Inputs are DECIMAL, so the product is exact; no float-noise rounding, which would round tiny excesses down. #}
{% macro kalshi_fee(contracts, yes_price, rate, multiplier, rounded) -%}
    {%- set fee = rate ~ ' * ' ~ multiplier ~ ' * ' ~ contracts ~ ' * ' ~ yes_price ~ ' * (1 - ' ~ yes_price ~ ')' -%}
    {%- if rounded -%}
        (cast(ceil(({{ fee }}) * 100) / 100 as decimal(24, 2)))
    {%- else -%}
        ({{ fee }})
    {%- endif -%}
{%- endmacro %}
