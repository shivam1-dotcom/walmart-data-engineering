{% test positive(model, column_name) %}
    select {{ column_name }}
    from {{ model }}
    where {{ column_name }} <= 0
{% endtest %}

{% test valid_history(model, business_key) %}
    with periods as (
        select
            {{ business_key }},
            observed_from,
            valid_from,
            valid_to,
            row_number() over (
                partition by {{ business_key }} order by valid_from
            ) as version_number,
            lead(valid_from) over (
                partition by {{ business_key }} order by valid_from
            ) as next_start,
            sum(case when valid_to is null then 1 else 0 end) over (
                partition by {{ business_key }}
            ) as open_versions
        from {{ model }}
    )
    select *
    from periods
    where open_versions <> 1 or valid_from is null or observed_from is null
       or valid_from > observed_from or observed_from >= valid_to
       or (version_number > 1 and valid_from <> observed_from)
       or (valid_to is null and next_start is not null)
       or (valid_to is not null and (next_start is null or valid_to <> next_start))
{% endtest %}
