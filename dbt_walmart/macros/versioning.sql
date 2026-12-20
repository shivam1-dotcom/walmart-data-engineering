{% macro effective_start(key) -%}
    {# On bootstrap the first update may postdate existing orders. Extend only
       the first observed version to creation and flag the affected facts. #}
    case when row_number() over (partition by {{ key }} order by observed_from) = 1
         then created_at else observed_from end
{%- endmacro %}

{% macro valid_at(dimension, instant) -%}
    {{ instant }} >= {{ dimension }}.valid_from
    and ({{ instant }} < {{ dimension }}.valid_to or {{ dimension }}.valid_to is null)
{%- endmacro %}
