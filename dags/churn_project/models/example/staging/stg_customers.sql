with raw_customers as (
    select * from {{ source ('raw_source', 'customers') }}
)
select
    customer_id,
    first_name,
    last_name,
    email, 
    signup_date:: date as signup_date
from raw_customers