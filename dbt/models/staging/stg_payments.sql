select payment_id, order_id, payment_type, payment_value, created_at
from {{ source('raw', 'payments') }}
