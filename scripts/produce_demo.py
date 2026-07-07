from stream_inference.config import get_settings
from stream_inference.producer import send_events, synthetic_events

settings = get_settings()
normal = send_events(
    synthetic_events(100, drifted=False, seed=7),
    topic=settings.input_topic,
    bootstrap=settings.kafka_bootstrap,
)
drifted = send_events(
    synthetic_events(100, drifted=True, seed=8),
    topic=settings.input_topic,
    bootstrap=settings.kafka_bootstrap,
)
print({"normal": normal, "drifted": drifted})
