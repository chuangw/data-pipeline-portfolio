-- Thin wrapper over the snapshot that renames dbt's internal SCD2 columns
-- (dbt_valid_from/dbt_valid_to) to business-friendly names, and handles the
-- "reactivated record" edge case: if a customer's row was end-dated and then
-- a new current row was created later, both versions are preserved here --
-- that IS the reactivation history, no special-casing needed.

select
    dbt_scd_id as dim_customer_key,
    customer_id,
    name,
    email,
    status,
    registration_date,
    dbt_valid_from as effective_start_date,
    coalesce(dbt_valid_to, timestamp '9999-12-31') as effective_end_date,
    (dbt_valid_to is null) as is_current
from {{ ref('customers_snapshot') }}
