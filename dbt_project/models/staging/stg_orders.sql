-- Cleans raw.orders and de-duplicates by order_id, since the API extractor
-- may re-pull overlapping date ranges on retry.

with source as (
    select * from {{ source('raw', 'orders') }}
),

deduped as (
    select
        *,
        row_number() over (
            partition by order_id
            order by _extracted_at desc
        ) as rn
    from source
)

select
    order_id,
    customer_id,
    order_date,
    total_amount
from deduped
where rn = 1
  and order_id is not null
  and total_amount >= 0
