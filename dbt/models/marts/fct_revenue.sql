select
    date_trunc('day', o.order_timestamp)::date as order_date,
    count(distinct o.order_id)                  as orders,
    sum(p.payment_value)                        as revenue
from {{ ref('stg_orders') }} o
join {{ ref('stg_payments') }} p using (order_id)
where o.order_status <> 'canceled'
group by 1
