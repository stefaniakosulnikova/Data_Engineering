{{ config(
    materialized='incremental',
    unique_key='order_item_id',
    incremental_strategy='delete+insert',
    distributed_by='order_id',
    orientation='column'
) }}
-- мы Дописыв только позиции заказов новее уже загруженного ordered_at.
-- Правка старой строки (скидка, статус оплаты, удаление) этим фильтром не видна:

select
    i.order_item_id,
    i.order_id,
    i.product_id,
    o.customer_id,
    o.order_date,
    o.ordered_at,
    i.quantity,
    i.unit_price,
    i.discount_amount,
    i.line_amount,
    o.is_confirmed
from {{ ref('stg_shop__order_items') }} as i
inner join {{ ref('int_orders_with_payments') }} as o
    on o.order_id = i.order_id
where not o.is_test_order
{% if is_incremental() %}
    and o.ordered_at > (
        select coalesce(max(ordered_at), timestamp '1900-01-01')
        from {{ this }}
    )
{% endif %}