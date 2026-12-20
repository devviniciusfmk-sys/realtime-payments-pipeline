-- Hold reversals with no matching capture until its source event arrives.
select * from {{ ref('int_payment_lifecycle') }}
where refunded_minor + chargeback_minor > captured_minor
