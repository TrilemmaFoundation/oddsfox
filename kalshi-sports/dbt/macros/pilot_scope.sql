{% macro is_pilot() -%}
    {{ return(env_var('KALSHI_REPORT_PLAN', 'full') == 'pilot') }}
{%- endmacro %}

{% macro pilot_windows() -%}
    select work_key, ticker, dataset, start_ts, end_ts
    from {{ source('ops', 'fetches') }}
    where active and plan = 'pilot'
{%- endmacro %}

{% macro pilot_events() -%}
    select distinct json_extract_string(m.payload, '$.event_ticker') as event_ticker
    from {{ source('bronze', 'markets') }} m
    where {{ committed_catalog() }}
      and exists (select 1 from ({{ pilot_windows() }}) w where w.ticker = m.ticker)
{%- endmacro %}

{% macro bronze_history(dataset) -%}
    {%- set relation = source('bronze', dataset) -%}
    {%- if execute and is_pilot()
        and adapter.get_relation(database=relation.database, schema=relation.schema, identifier=relation.identifier) is none -%}
        {%- set totals = run_query(
            "select coalesce(sum(rows_loaded), 0) from " ~ source('ops', 'fetches') ~
            " where plan = 'pilot' and active and dataset = '" ~ dataset ~ "'"
        ) -%}
        {%- if totals.columns[0].values()[0] != 0 -%}
            {{ exceptions.raise_compiler_error('Missing Bronze table with committed pilot rows: ' ~ dataset) }}
        {%- endif -%}
        (select null::varchar as entity_id, null::varchar as ticker, null::varchar as payload,
                null::varchar as endpoint, null::varchar as work_key,
                null::timestamptz as captured_at where false)
    {%- else -%}
        {{ relation }}
    {%- endif -%}
{%- endmacro %}
