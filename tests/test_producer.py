import json
from datetime import UTC, datetime

from payments.producer import events


def test_synthetic_delivery():
    start = datetime(2026, 1, 1, tzinfo=UTC)
    rows = list(events(1200, 42, start))
    assert rows == sorted(rows) == list(events(1200, 42, start))
    assert len({p for _, _, _, p in rows}) < len(rows)
    assert any(not p.endswith("}") for _, _, _, p in rows)
    valid = [(t, json.loads(p)) for t, _, _, p in rows if p.endswith("}")]
    assert any(
        (t - datetime.fromisoformat(r["occurred_at"])).total_seconds() >= 120
        for t, r in valid
    )
    assert {r["gateway"] for _, r in valid if "gateway" in r} == {
        "Stripe",
        "Adyen",
        "PayPal",
    }
