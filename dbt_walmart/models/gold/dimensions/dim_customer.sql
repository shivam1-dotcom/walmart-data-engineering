-- No names or contact information in the reporting layer.
select
    customer_key,
    customer_id,
    home_store_id,
    city,
    state_code,
    is_member,
    is_active,
    {{ effective_start('customer_id') }} as valid_from,
    observed_from,
    valid_to,
    valid_to is null as is_current
from {{ ref('int_customer_versions') }}
