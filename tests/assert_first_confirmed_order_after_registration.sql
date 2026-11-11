select
    customer_id,
    registered_at,
    first_confirmed_at,
    first_confirmed_order_id
from {{ ref('dim_customers') }}
where first_confirmed_at is not null
  and first_confirmed_at < registered_at