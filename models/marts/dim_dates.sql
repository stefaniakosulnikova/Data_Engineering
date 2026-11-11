{{ config(
    distributed_replicated=true
) }}
with bounds as (
    select
        min(order_date) as start_date,
        max(order_date) as end_date
    from {{ ref('stg_shop__orders') }}
),
spine as (
    select generate_series(start_date, end_date, interval '1 day')::date as date_day
    from bounds
)
select
    date_day,
    extract(year from date_day)::integer as year,
    extract(quarter from date_day)::integer as quarter,
    extract(month from date_day)::integer as month,
    extract(isodow from date_day)::integer as day_of_week,
    case extract(isodow from date_day)
        when 1 then 'понедельник'
        when 2 then 'вторник'
        when 3 then 'среда'
        when 4 then 'четверг'
        when 5 then 'пятница'
        when 6 then 'суббота'
        when 7 then 'воскресенье'
    end as day_name,
    extract(isodow from date_day) in (6, 7) as is_weekend
from spine
