import argparse
from functools import partial
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, from_json, struct, to_json
from pyspark.sql.types import DoubleType, LongType, StructField, StructType

from diabetes_transformations import FEATURES
from spark_diabetes import ARTIFACTS, create_spark_session


RECORD_SCHEMA = StructType([
    StructField("record_id", LongType()),
    *(StructField(name, DoubleType()) for name in FEATURES),
])


def process_batch(
    batch: DataFrame,
    batch_id: int,
    *,
    model: PipelineModel,
    bootstrap_servers: str,
) -> None:
    records = batch.select(
        from_json(col("value").cast("string"), RECORD_SCHEMA, {"mode": "FAILFAST"}).alias("record")
    ).select("record.*")

    predictions = model.transform(records)
    messages = predictions.select(
        col("record_id").cast("string").alias("key"),
        to_json(struct(
            "record_id", *FEATURES, col("prediction").cast("int").alias("prediction")
        )).alias("value"),
    )
    (
        messages.write.format("kafka")
        .mode("append")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", "health_data_predicted")
        .save()
    )
    print(f"Published micro-batch {batch_id} to health_data_predicted.", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Score Kafka micro-batches with the saved Spark model.")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--model", type=Path, default=ARTIFACTS / "best_model")
    parser.add_argument("--checkpoint", type=Path, default=ARTIFACTS / "online-prediction-checkpoint")
    parser.add_argument("--available-now", action="store_true", help="Process the current backlog and stop.")
    args = parser.parse_args()

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        model = PipelineModel.load(args.model.resolve().as_uri())
        kafka = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", "health_data")
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", 20000)
            .load()
        )
        writer = (
            kafka.writeStream
            .foreachBatch(partial(process_batch, model=model, bootstrap_servers=args.bootstrap_servers))
            .outputMode("append")
            .option("checkpointLocation", args.checkpoint.resolve().as_uri())
        )
        writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime="2 seconds")
        writer.start().awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
