from stream_inference.core import TransactionEvent
from stream_inference.producer import send_events, synthetic_events


class FakeProducer:
    def __init__(self):
        self.sent = []
        self.flushed = False
        self.closed = False

    def send(self, topic, value):
        self.sent.append((topic, value))

    def flush(self):
        self.flushed = True

    def close(self):
        self.closed = True


def test_producer_sends_events() -> None:
    fake = FakeProducer()
    count = send_events(
        [TransactionEvent("e1", 10, 1, 10)],
        topic="transactions",
        bootstrap="unused",
        producer_factory=lambda: fake,
    )
    assert count == 1
    assert fake.sent[0][1]["event_id"] == "e1"
    assert fake.flushed and fake.closed


def test_synthetic_drift_changes_amount_distribution() -> None:
    normal = list(synthetic_events(50, drifted=False, seed=1))
    drifted = list(synthetic_events(50, drifted=True, seed=1))
    assert sum(event.amount for event in drifted) > sum(event.amount for event in normal)
