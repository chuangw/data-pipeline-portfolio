with source as (
    select * from {{ source('raw', 'order_items') }}
)

select distinct
    order_id,
    product_id,
    quantity,
    unit_price
from source
where quantity > 0
  and unit_price >= 0
