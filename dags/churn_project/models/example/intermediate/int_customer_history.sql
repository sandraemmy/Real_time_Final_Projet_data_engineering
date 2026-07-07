with customers as (
    select * from {{ ref('stg_customers') }}
),
subscriptions as (
    select * from {{ ref('stg_subscriptions') }}
)
select
    c.customer_id,
    c.signup_date,
    s.status,
    s.end_date,
    (s.end_date - c.signup_date) as customer_tenure_days
from customers c
left join subscriptions s on c.customer_id = s.customer_id