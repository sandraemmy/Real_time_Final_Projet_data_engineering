with history as (
    select * from {{ ref('int_customer_history') }}
)
select
    customer_id,
    customer_tenure_days,
    status as churn_status,
    case when status = 'Churned' then 1 else 0 end as is_churned,
    case when status = 'Churned' and customer_tenure_days < 90 then 1 else 0 end as is_early_churn
from history