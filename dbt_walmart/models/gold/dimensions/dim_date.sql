with bounds as (
    select min(sale_date) as first_day, max(sale_date) as last_day
    from {{ ref('int_order_context') }}
),
calendar as (
    select {{ calendar_days('first_day', 'last_day') }} as sale_date
    from bounds
)
select
    {{ date_key('sale_date') }} as date_key,
    sale_date,
    year(sale_date) as sale_year,
    quarter(sale_date) as sale_quarter,
    month(sale_date) as sale_month,
    dayofmonth(sale_date) as day_of_month,
    cast(date_trunc('month', sale_date) as date) as month_start
from calendar
