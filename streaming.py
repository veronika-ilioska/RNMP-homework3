import argparse
from functools import partial
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import DoubleType, LongType, StructField, StructType

from spark_diabetes import ARTIFACTS, create_spark_session


RECORD_ID = "record_id"
FEATURES = [
    "HighBP", "HighChol", "CholCheck", "BMI", "Smoker", "Stroke",
    "HeartDiseaseorAttack", "PhysActivity", "Fruits", "Veggies",
    "HvyAlcoholConsump", "AnyHealthcare", "NoDocbcCost", "GenHlth",
    "MentHlth", "PhysHlth", "DiffWalk", "Sex", "Age", "Education", "Income",
]

HEALTH_DATA = "health_data"
HEALTH_PREDICTIONS = "health_data_predicted"

RECORD_SCHEMA = StructType([
    StructField(RECORD_ID, LongType()),
    *(StructField(name, DoubleType()) for name in FEATURES),
])


def process_batch(
    batch: DataFrame,
    batch_id: int,
    *,
    pipeline: PipelineModel,
    bootstrap_servers: str,
) -> None:
    records = batch.select(
        F.from_json(F.col("value").cast("string"), RECORD_SCHEMA, {"mode": "FAILFAST"}).alias("record")
    ).select("record.*")

    predictions = pipeline.transform(records)
    messages = predictions.select(
        F.col(RECORD_ID).cast("string").alias("key"),
        F.to_json(F.struct(
            RECORD_ID, *FEATURES, F.col("prediction").cast("int").alias("prediction")
        )).alias("value"),
    )

    (
        messages.write.format("kafka")
        .mode("append")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", HEALTH_PREDICTIONS)
        .save()
    )
    print(f"Published micro-batch {batch_id} to {HEALTH_PREDICTIONS}.", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Score Kafka micro-batches with the saved Spark model.")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--model", type=Path, default=ARTIFACTS / "best_model")
    parser.add_argument("--checkpoint", type=Path, default=ARTIFACTS / "online-prediction-checkpoint")
    parser.add_argument("--available-now", action="store_true", help="Score the current backlog and stop.")
    args = parser.parse_args()

    spark = create_spark_session()
    try:
        pipeline = PipelineModel.load(args.model.resolve().as_uri())
        kafka = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", HEALTH_DATA)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", 20000)
            .load()
        )
        batch_processor = partial(process_batch, pipeline=pipeline, bootstrap_servers=args.bootstrap_servers)
        writer = (
            kafka.writeStream.foreachBatch(batch_processor)
            .outputMode("append")
            .option("checkpointLocation", args.checkpoint.resolve().as_uri())
        )
        writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime="2 seconds")
        print(f"Scoring {HEALTH_DATA} and writing keyed predictions to {HEALTH_PREDICTIONS}.", flush=True)
        writer.start().awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
