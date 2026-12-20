select payment_id,
    count(distinct gateway) as gateways,
    count(distinct currency) as currencies,
    count(distinct amount_minor) as amounts
from {{ ref('stg_payment_events') }}
group by payment_id
having count(distinct gateway) > 1 or count(distinct currency) > 1
    or count(distinct amount_minor) > 1
