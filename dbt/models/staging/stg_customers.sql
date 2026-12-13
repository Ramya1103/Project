select customer_id, email, state from {{ source('raw', 'customers') }}
