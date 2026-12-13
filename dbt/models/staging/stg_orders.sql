select
    order_id,
    customer_id,
    order_amount,
    order_status,
    order_timestamp,
    updated_at
from {{ source('raw', 'orders') }}
