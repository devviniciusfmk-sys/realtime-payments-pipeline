"""Generate deterministic synthetic gateway events in simulated delivery order."""

import argparse
import heapq
import json
import random
from datetime import UTC, datetime, timedelta


def events(count, seed, start):
    rng = random.Random(seed)
    pending = []
    sequence = 0
    for index in range(count):
        created = start + timedelta(seconds=index)
        payment = f"payment-{index}"
        gateway = rng.choice(["Stripe", "Adyen", "PayPal"])
        amount = rng.randint(100, 25000)
        currency = rng.choice(["BRL", "USD", "EUR"])
        stages = [(0, "authorized")]
        if rng.random() < 0.85:
            stages.append((15, "captured"))
            outcome = rng.random()
            if outcome < 0.10:
                stages.append((3000, "refunded" if outcome < 0.08 else "chargeback"))
        else:
            stages.append((15, "failed"))
        for seconds, status in stages:
            occurred = created + timedelta(seconds=seconds)
            delivery = occurred
            if rng.random() < 0.03:
                delivery += timedelta(seconds=rng.randint(120, 480))
            record = {
                "event_id": f"{payment}-{status}",
                "payment_id": payment,
                "gateway": gateway,
                "amount_minor": amount,
                "currency": currency,
                "status": status,
                "occurred_at": occurred.isoformat(),
            }
            malformed = rng.randrange(300)
            if malformed == 0:
                del record["gateway"]
            elif malformed == 1:
                record["status"] = "authorised"
            payload = json.dumps(record)
            if malformed == 2:
                payload = payload[:-1]
            for copy in range(1 + (rng.random() < 0.02)):
                sequence += 1
                heapq.heappush(
                    pending,
                    (delivery + timedelta(seconds=copy), sequence, payment, payload),
                )
        while pending and pending[0][0] <= created:
            yield heapq.heappop(pending)
    while pending:
        yield heapq.heappop(pending)


def publish():
    from confluent_kafka import Producer

    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--count", default=1000, type=int)
    parser.add_argument("--seed", default=42, type=int)
    args = parser.parse_args()
    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "zstd",
        }
    )
    failures = []

    def delivered(error, message):
        if error:
            failures.append(str(error))

    start = datetime(2026, 1, 1, tzinfo=UTC)
    for delivery, _, key, payload in events(args.count, args.seed, start):
        while True:
            try:
                producer.produce(
                    "payments.events",
                    key=key,
                    value=payload,
                    timestamp=int(delivery.timestamp() * 1000),
                    on_delivery=delivered,
                )
                break
            except BufferError:
                producer.poll(1)
        producer.poll(0)
    if producer.flush(60) or failures:
        raise RuntimeError(f"Kafka delivery incomplete: {failures[:1]}")


if __name__ == "__main__":
    publish()
