select payment_date, gateway, count(*)::number(38,0) as payments,
    (sum(case when captured_minor > 0 then 1 else 0 end) / count(*))::number(18,6) as approval_rate,
    (sum(case when refunded_minor > 0 then 1 else 0 end) /
        nullif(sum(case when captured_minor > 0 then 1 else 0 end),0))::number(18,6) as refund_rate,
    (sum(case when chargeback_minor > 0 then 1 else 0 end) /
        nullif(sum(case when captured_minor > 0 then 1 else 0 end),0))::number(18,6) as chargeback_rate,
    sum(net_brl)::number(18,2) as net_brl
from {{ ref('fct_payments') }}
group by payment_date, gateway
