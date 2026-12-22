import json
from pathlib import Path

import mlflow
import mlflow.spark

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

from diabetes_transformations import read_diabetes_csv


ARTIFACTS = Path("artifacts")
EXPERIMENT = "Diabetes classification"
REGISTERED_MODEL = "diabetes-classifier"


def configure_tracking():
    ARTIFACTS.mkdir(exist_ok=True)

    mlflow.set_tracking_uri("sqlite:///artifacts/mlflow.db")
    mlflow.set_experiment(EXPERIMENT)


def publish_results(pipeline, summary):

    with mlflow.start_run(run_id=summary["best"]["run_id"]):

        mlflow.set_tag("selected", "true")

        logged = mlflow.spark.log_model(
            pipeline,
            artifact_path="model"
        )

        registered = mlflow.register_model(
            logged.model_uri,
            REGISTERED_MODEL
        )

    registration = {
        "name": registered.name,
        "version": registered.version
    }

    summary["registered_model"] = registration

    with open(ARTIFACTS / "results.json", "w") as f:
        json.dump(summary, f, indent=2)

    return registration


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