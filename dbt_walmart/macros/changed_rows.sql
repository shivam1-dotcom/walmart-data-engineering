{% macro changed_rows(table_name, key) -%}
    {# Compare each key with its own last version. A late insert can predate the
       largest timestamp already in Silver. Avoid warehouse lookups on full compile. #}
    {% set incremental = not flags.FULL_REFRESH and is_incremental() %}
    with ranked as (
        select
            b.*,
            row_number() over (
                partition by {{ key }}
                order by updated_at desc, _ingested_at desc, _run_id desc
            ) as version_rank
        from {{ source('bronze', table_name) }} b
    ),
    changed as (
        select b.*
        from ranked b
        {% if incremental %}
        left join {{ this }} existing on b.{{ key }} = existing.{{ key }}
        {% endif %}
        where b.version_rank = 1
        {% if incremental %}
          and (existing.{{ key }} is null or b.updated_at > existing.updated_at)
        {% endif %}
    )
{%- endmacro %}

{% macro audit_columns() -%}
    created_at,
    updated_at,
    _ingested_at as ingested_at,
    _run_id as source_run_id
{%- endmacro %}
