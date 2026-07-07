"""Spark Structured Streaming job: Redpanda -> model inference -> Delta tables."""
from __future__ import annotations

from pathlib import Path

from stream_inference.config import get_settings
from stream_inference.core import DriftMonitor, TransactionEvent
from stream_inference.modeling import load_artifacts
from stream_inference.processor import StreamingProcessor


def process_records(records: list[dict[str, object]], processor: StreamingProcessor):
    predictions = [processor.process(TransactionEvent(**record)) for record in records]
    if not predictions:
        return predictions, []
    drift_scores = [float(row["drift_score"]) for row in predictions]
    alerts = sum(bool(row["drift_alert"]) for row in predictions)
    labeled = [row for row in predictions if row.get("label") is not None]
    metric = {
        "batch_size": len(predictions),
        "avg_drift_score": sum(drift_scores) / len(drift_scores),
        "max_drift_score": max(drift_scores),
        "drift_alert_count": alerts,
        "drift_alert_rate": alerts / len(predictions),
        "labeled_count": len(labeled),
        "rolling_accuracy": (
            sum(int(row.get("correct", 0)) for row in labeled) / len(labeled)
            if labeled
            else None
        ),
    }
    return predictions, [metric]


def build_spark():  # pragma: no cover - exercised by Docker integration
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName("streaming-inference")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return configure_spark_with_delta_pip(
        builder,
        extra_packages=["org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"],
    ).getOrCreate()


def main() -> None:  # pragma: no cover - exercised by Docker integration
    from pyspark.sql import functions as functions
    from pyspark.sql import types

    settings = get_settings()
    model, baseline = load_artifacts(settings.model_path, settings.baseline_path)
    processor = StreamingProcessor(
        model,
        DriftMonitor(baseline["mean"], baseline["std"], settings.drift_threshold),
    )
    spark = build_spark()
    schema = types.StructType(
        [
            types.StructField("event_id", types.StringType(), False),
            types.StructField("amount", types.DoubleType(), False),
            types.StructField("hour", types.IntegerType(), False),
            types.StructField("account_age_days", types.IntegerType(), False),
            types.StructField("label", types.IntegerType(), True),
        ]
    )
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", settings.input_topic)
        .option("startingOffsets", "earliest")
        .load()
    )
    events = raw.select(
        functions.from_json(functions.col("value").cast("string"), schema).alias("event")
    ).select("event.*")

    prediction_schema = types.StructType(
        [
            types.StructField("event_id", types.StringType(), False),
            types.StructField("amount", types.DoubleType(), False),
            types.StructField("hour", types.IntegerType(), False),
            types.StructField("account_age_days", types.IntegerType(), False),
            types.StructField("label", types.IntegerType(), True),
            types.StructField("features", types.ArrayType(types.DoubleType()), False),
            types.StructField("fraud_probability", types.DoubleType(), False),
            types.StructField("prediction", types.IntegerType(), False),
            types.StructField("drift_score", types.DoubleType(), False),
            types.StructField("drift_alert", types.BooleanType(), False),
            types.StructField("model_version", types.StringType(), False),
            types.StructField("processed_at", types.StringType(), False),
            types.StructField("correct", types.IntegerType(), True),
        ]
    )
    metric_schema = types.StructType(
        [
            types.StructField("batch_size", types.IntegerType(), False),
            types.StructField("avg_drift_score", types.DoubleType(), False),
            types.StructField("max_drift_score", types.DoubleType(), False),
            types.StructField("drift_alert_count", types.IntegerType(), False),
            types.StructField("drift_alert_rate", types.DoubleType(), False),
            types.StructField("labeled_count", types.IntegerType(), False),
            types.StructField("rolling_accuracy", types.DoubleType(), True),
            types.StructField("batch_id", types.LongType(), False),
        ]
    )

    def handle_batch(frame, batch_id: int) -> None:
        records = [row.asDict(recursive=True) for row in frame.collect()]
        predictions, metrics = process_records(records, processor)
        for prediction in predictions:
            prediction.setdefault("correct", None)
        if predictions:
            spark.createDataFrame(predictions, schema=prediction_schema).withColumn(
                "batch_id", functions.lit(batch_id)
            ).write.format("delta").mode("append").save(settings.predictions_path)
        if metrics:
            metrics[0]["batch_id"] = batch_id
            spark.createDataFrame(metrics, schema=metric_schema).write.format("delta").mode("append").save(
                settings.drift_metrics_path
            )

    query = (
        events.writeStream.foreachBatch(handle_batch)
        .option("checkpointLocation", str(Path(settings.checkpoint_path) / "inference"))
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":  # pragma: no cover
    main()
