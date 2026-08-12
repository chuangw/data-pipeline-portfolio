with source as (
    select * from {{ source('raw', 'products') }}
),

deduped as (
    select
        *,
        row_number() over (
            partition by product_id
            order by _extracted_at desc
        ) as rn
    from source
)

select
    product_id,
    trim(name)     as name,
    trim(category) as category,
    price,
    trim(supplier) as supplier
from deduped
where rn = 1
  and product_id is not null
  and price >= 0
