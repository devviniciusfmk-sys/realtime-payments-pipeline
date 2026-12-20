select payment_id, gateway, currency, min(cast(occurred_at as date)) as payment_date,
    max(case when status = 'captured' then amount_minor else 0 end) as captured_minor,
    max(case when status = 'refunded' then amount_minor else 0 end) as refunded_minor,
    max(case when status = 'chargeback' then amount_minor else 0 end) as chargeback_minor
from {{ ref('stg_payment_events') }}
group by payment_id, gateway, currency
