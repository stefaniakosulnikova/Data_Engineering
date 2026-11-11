{{ config(severity='warn') }}
-- Реальная ошибка источника, данные не правим.
-- Заказ 113: order_amount = 200, два успешных списания по 200, paid_amount = 400.
select
    order_id,
    order_amount,
    paid_amount,
    successful_payments_count
from {{ ref('fct_orders') }}
where is_confirmed
  and paid_amount > order_amount