# Architecture

Redpanda retains transaction events. Spark Structured Streaming parses a typed schema and invokes a
micro-batch handler. The handler loads a persisted scikit-learn pipeline, produces request-level
predictions, and derives batch drift and labeled-accuracy metrics. Predictions and metrics are
appended to separate Delta tables while Spark checkpoint state records source progress.
