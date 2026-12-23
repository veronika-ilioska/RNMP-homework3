import json
from pathlib import Path

import mlflow
import mlflow.spark

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

from diabetes_transformations import read_diabetes_csv


ARTIFACTS = Path("artifacts")

def configure_tracking():
    ARTIFACTS.mkdir(exist_ok=True)

    mlflow.set_tracking_uri("sqlite:///artifacts/mlflow.db")
    mlflow.set_experiment("Diabetes classification")


def create_spark_session():
    return SparkSession.builder \
        .appName("DiabetesClassification") \
        .master("local[*]") \
        .getOrCreate()


def predict_online(spark, online, model_path):

    model = PipelineModel.load(str(model_path))

    df = read_diabetes_csv(spark, online)

    return model.transform(df)


if __name__ == "__main__":

    spark = create_spark_session()

    predictions = predict_online(
        spark,
        "data/online.csv",
        "artifacts/best_model"
    )

    predictions.groupBy("prediction").count().show()

    spark.stop()