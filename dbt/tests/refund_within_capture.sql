select payment_id from {{ ref('fct_payments') }} where refunded_minor + chargeback_minor > captured_minor
