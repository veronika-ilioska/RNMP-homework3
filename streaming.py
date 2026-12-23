import os

from pyspark.ml import PipelineModel
from pyspark.sql.functions import col, from_json, struct, to_json
from pyspark.sql.types import DoubleType, LongType, StructField, StructType

from diabetes_transformations import FEATURES
from spark_diabetes import create_spark_session


bootstrap_servers = os.environ.get(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
)

spark = create_spark_session()
spark.sparkContext.setLogLevel("WARN")

model = PipelineModel.load("artifacts/best_model")

schema = StructType(
    [StructField("record_id", LongType())] +
    [StructField(c, DoubleType()) for c in FEATURES]
)

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", bootstrap_servers) \
    .option("subscribe", "health_data") \
    .option("startingOffsets", "earliest") \
    .load()

df = kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("record")
).select("record.*")


def process_batch(batch, batch_id):

    predictions = model.transform(batch)

    predictions = predictions.select(
        "record_id",
        *FEATURES,
        col("prediction").cast("int").alias("prediction")
    )

    messages = predictions.select(
        col("record_id").cast("string").alias("key"),
        to_json(struct("*")).alias("value")
    )

    messages.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", bootstrap_servers) \
        .option("topic", "health_data_predicted") \
        .save()

    print("Processed batch:", batch_id)


query = df.writeStream \
    .foreachBatch(process_batch) \
    .outputMode("append") \
    .option("checkpointLocation", "artifacts/online-prediction-checkpoint") \
    .start()

query.awaitTermination()