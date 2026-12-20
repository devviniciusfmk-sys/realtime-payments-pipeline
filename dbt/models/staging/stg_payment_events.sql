select event_id, payment_id, occurred_at, gateway, currency, status, amount_minor
from {{ source('raw', 'payment_events') }}
qualify row_number() over (partition by event_id order by ingested_at, "PARTITION", "OFFSET") = 1
