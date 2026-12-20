select
    s.store_id,
    s.store_number,
    s.store_type,
    s.city,
    s.state_code,
    r.state_name,
    r.region,
    s.postal_code,
    s.time_zone,
    s.is_active
from {{ ref('stg_stores') }} s
left join {{ ref('stg_state_regions') }} r on s.state_code = r.state_code
