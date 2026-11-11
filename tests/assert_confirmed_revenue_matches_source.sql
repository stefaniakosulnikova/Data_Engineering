with source_payments as (
    select
        order_id,
        count(*) filter (
            where payment_status = 'success' and amount >= 0
        ) as successful_payments_count
    from {{ source('shop', 'payments') }}
    group by order_id
),
source_confirmed as (
    select coalesce(sum(o.total_amount), 0) as confirmed_revenue
    from {{ source('shop', 'orders') }} as o
    inner join source_payments as p
        on p.order_id = o.order_id
    where o.status = 'paid'
      and p.successful_payments_count > 0
),
mart_confirmed as (
    select coalesce(sum(order_amount), 0) as confirmed_revenue
    from {{ ref('fct_orders') }}
    where is_confirmed
)
select
    m.confirmed_revenue as mart_revenue,
    s.confirmed_revenue as source_revenue
from mart_confirmed as m
cross join source_confirmed as s
where m.confirmed_revenue is distinct from s.confirmed_revenue