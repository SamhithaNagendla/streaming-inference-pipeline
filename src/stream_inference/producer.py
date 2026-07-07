from __future__ import annotations

import json
import random
import time
from collections.abc import Iterable
from uuid import uuid4

from stream_inference.core import TransactionEvent


def send_events(
    events: Iterable[TransactionEvent],
    *,
    topic: str,
    bootstrap: str,
    producer_factory=None,
    delay_seconds: float = 0.0,
) -> int:
    if producer_factory is None:  # pragma: no cover - real Kafka path
        from kafka import KafkaProducer

        def producer_factory():
            return KafkaProducer(
                bootstrap_servers=bootstrap,
                value_serializer=lambda value: json.dumps(value).encode(),
            )

    producer = producer_factory()
    count = 0
    try:
        for event in events:
            producer.send(topic, event.__dict__)
            count += 1
            if delay_seconds:
                time.sleep(delay_seconds)
        producer.flush()
    finally:
        producer.close()
    return count


def synthetic_events(count: int, *, drifted: bool = False, seed: int = 7):
    rng = random.Random(seed)
    for _ in range(count):
        amount = rng.expovariate(1 / (600 if drifted else 80))
        yield TransactionEvent(
            event_id=str(uuid4()),
            amount=round(amount, 2),
            hour=rng.randrange(24),
            account_age_days=rng.randrange(1, 3000),
        )
