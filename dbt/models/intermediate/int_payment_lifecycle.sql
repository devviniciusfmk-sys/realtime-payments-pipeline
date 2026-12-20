select payment_id, gateway, currency, min(cast(occurred_at as date)) as payment_date,
    max(case when status = 'captured' then amount_minor else 0 end) as captured_minor,
    max(case when status = 'refunded' then amount_minor else 0 end) as refunded_minor,
    max(case when status = 'chargeback' then amount_minor else 0 end) as chargeback_minor
from {{ ref('stg_payment_events') }}
where payment_id not in (select payment_id from {{ ref('int_conflicting_payments') }})
group by payment_id, gateway, currency
