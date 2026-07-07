with raw_subscriptions as (
    select * from {{ source('raw_source', 'subscriptions') }}
)
select
    customer_id,
    status,
    end_date::date as end_date
from raw_subscriptions