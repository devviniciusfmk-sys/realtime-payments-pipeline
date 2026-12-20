{{ config(
    materialized='incremental',
    unique_key='payment_id',
    incremental_strategy='merge',
    post_hook="delete from {{ this }} where payment_id in (select payment_id from {{ ref('int_unmatched_reversals') }} union all select payment_id from {{ ref('int_conflicting_payments') }})"
) }}
select p.*, (p.captured_minor - p.refunded_minor - p.chargeback_minor) * fx.brl_per_unit / 100 as net_brl
from {{ ref('int_payment_lifecycle') }} p
join {{ ref('fx') }} fx on fx.currency = p.currency
where not exists (
    select 1 from {{ ref('int_unmatched_reversals') }} u where u.payment_id = p.payment_id
)
