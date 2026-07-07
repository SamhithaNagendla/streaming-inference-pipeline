import random

from stream_inference.core import DriftMonitor, TransactionEvent
from stream_inference.modeling import train_and_save
from stream_inference.processor import StreamingProcessor

model, baseline = train_and_save("/tmp/model.joblib", "/tmp/baseline.json")
processor = StreamingProcessor(
    model,
    DriftMonitor(baseline["mean"], baseline["std"]),
)
rows = []
for index in range(1000):
    rows.append(
        processor.process(
            TransactionEvent(
                event_id=str(index),
                amount=random.random() * 100,
                hour=index % 24,
                account_age_days=index % 3650,
            )
        )
    )
print({"processed": len(rows), "drift_alerts": sum(row["drift_alert"] for row in rows)})
