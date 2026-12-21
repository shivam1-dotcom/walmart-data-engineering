{% macro changed_rows(table_name, key) -%}
    {# Eliminate unchanged versions before sorting. A missing key survives regardless
       of age. Bronze rejects null stamps and ambiguous equal-time payloads. #}
    with candidates as (
        select b.*
        from {{ source('bronze', table_name) }} b
        {% if not flags.FULL_REFRESH and is_incremental() %}
        where not exists (
            select 1 from {{ this }} existing
            where existing.{{ key }} = b.{{ key }}
              and existing.updated_at >= b.updated_at
        )
        {% endif %}
    ),
    ranked as (
        select
            candidates.*,
            row_number() over (
                partition by {{ key }}
                order by updated_at desc, _ingested_at desc, _run_id desc
            ) as version_rank
        from candidates
    ),
    changed as (
        select * from ranked where version_rank = 1
    )
{%- endmacro %}

{% macro audit_columns() -%}
    created_at,
    updated_at,
    _ingested_at as ingested_at,
    _run_id as source_run_id
{%- endmacro %}
