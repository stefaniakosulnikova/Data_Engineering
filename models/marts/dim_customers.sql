{{ config(
    distributed_replicated=true
) }}
with confirmed as (
    select *
    from {{ ref('fct_orders') }}
    where is_confirmed
),
first_purchase as (
    select
        customer_id,
        order_id as first_confirmed_order_id,
        ordered_at as first_confirmed_at
    from (
        select
            customer_id,
            order_id,
            ordered_at,
            row_number() over (
                partition by customer_id
                order by ordered_at, order_id
            ) as purchase_rank
        from confirmed
    ) as ranked
    where purchase_rank = 1
),
totals as (
    select
        customer_id,
        count(*) as confirmed_orders_count,
        sum(order_amount) as confirmed_revenue
    from confirmed
    group by customer_id
)
select
    c.customer_id,
    c.registered_at,
    c.registration_date,
    c.city,
    c.acquisition_channel,
    f.first_confirmed_order_id,
    f.first_confirmed_at,
    coalesce(t.confirmed_orders_count, 0) as confirmed_orders_count,
    coalesce(t.confirmed_revenue, 0) as confirmed_revenue,
    coalesce(t.confirmed_orders_count, 0) > 0 as is_buyer
from {{ ref('stg_shop__customers') }} as c
left join first_purchase as f
    on f.customer_id = c.customer_id
left join totals as t
    on t.customer_id = c.customer_id