{# Team named by a moneyline yes_option, with Kalshi display names mapped to FIFA names. #}
{% macro yes_team(yes_option) -%}
    case regexp_replace({{ yes_option }}, '^Reg Time: ', '')
    {%- for name, canonical in var('kalshi_team_name_aliases').items() %}
        when '{{ name }}' then '{{ canonical | replace("'", "''") }}'
    {%- endfor %}
        else regexp_replace({{ yes_option }}, '^Reg Time: ', '')
    end
{%- endmacro %}
