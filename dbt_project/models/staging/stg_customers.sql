-- Cleans and de-duplicates raw.customers before it feeds the SCD2 snapshot.
-- If the extractor lands the same customer_id twice in one run (retry,
-- overlapping windows), keep only the most recently extracted row.

with source as (
    select * from {{ source('raw', 'customers') }}
),

deduped as (
    select
        *,
        row_number() over (
            partition by customer_id
            order by _extracted_at desc
        ) as rn
    from source
)

select
    customer_id,
    trim(name)               as name,
    lower(trim(email))       as email,
    registration_date,
    coalesce(status, 'unknown') as status,
    last_updated
from deduped
where rn = 1
  and customer_id is not null
