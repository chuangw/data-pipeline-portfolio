-- Daily order facts by date and customer segment.
-- Segment is a simple lifetime-order-count tier -- swap for whatever
-- business definition you want; the point is fct_daily_orders shows how
-- to join the SCD2 dimension in at query time using effective dates,
-- which is the piece hand-rolled pipelines usually skip.

with orders as (
    select * from {{ ref('stg_orders') }}
),

customer_lifetime_orders as (
    select
        customer_id,
        count(*) as lifetime_order_count
    from orders
    group by customer_id
),

segmented as (
    select
        o.order_id,
        o.customer_id,
        o.order_date,
        o.total_amount,
        case
            when clo.lifetime_order_count >= 10 then 'vip'
            when clo.lifetime_order_count >= 3  then 'returning'
            else 'new'
        end as customer_segment
    from orders o
    left join customer_lifetime_orders clo using (customer_id)
)

select
    order_date,
    customer_segment,
    count(distinct order_id)          as order_count,
    count(distinct customer_id)       as unique_customers,
    sum(total_amount)                 as total_sales,
    round(avg(total_amount), 2)       as avg_order_value
from segmented
group by order_date, customer_segment
order by order_date, customer_segment
