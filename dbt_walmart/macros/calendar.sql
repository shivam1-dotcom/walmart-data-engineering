{% macro store_date(utc_instant, zone) -%}
    {% if target.type == 'duckdb' %}
        cast(timezone({{ zone }}, {{ utc_instant }}) as date)
    {% else %}
        cast(from_utc_timestamp({{ utc_instant }}, {{ zone }}) as date)
    {% endif %}
{%- endmacro %}

{% macro calendar_days(first_day, last_day) -%}
    {% if target.type == 'duckdb' %}
        cast(unnest(generate_series({{ first_day }}, {{ last_day }}, interval 1 day)) as date)
    {% else %}
        explode(sequence({{ first_day }}, {{ last_day }}, interval 1 day))
    {% endif %}
{%- endmacro %}

{% macro date_key(day) -%}
    cast(year({{ day }}) * 10000 + month({{ day }}) * 100 + dayofmonth({{ day }}) as int)
{%- endmacro %}
