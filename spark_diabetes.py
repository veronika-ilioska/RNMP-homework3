import argparse
import json
import os
from pathlib import Path

import mlflow
import mlflow.spark
from mlflow.models import ModelSignature
from mlflow.types import ColSpec, Schema
from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, SparkSession

from diabetes_transformations import FEATURES, read_diabetes_csv


PROJECT_DIR = Path(__file__).resolve().parent
ARTIFACTS = PROJECT_DIR / "artifacts"
EXPERIMENT = "BRFSS2015 diabetes classification"
REGISTERED_MODEL = "brfss2015-diabetes-classifier"


def configure_tracking() -> None:
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    mlflow.set_tracking_uri(f"sqlite:///{(ARTIFACTS / 'mlflow.db').as_posix()}")
    client = mlflow.MlflowClient()
    if client.get_experiment_by_name(EXPERIMENT) is None:
        client.create_experiment(EXPERIMENT, artifact_location=(ARTIFACTS / "mlflow-artifacts").as_uri())
    mlflow.set_experiment(EXPERIMENT)


def publish_results(pipeline: PipelineModel, summary: dict) -> dict:
    summary_path = ARTIFACTS / "results.json"
    summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    signature = ModelSignature(
        inputs=Schema([ColSpec("double", name) for name in FEATURES]),
        outputs=Schema([ColSpec("double")]),
    )
    with mlflow.start_run(run_id=summary["best"]["run_id"]):
        mlflow.set_tag("selected", "true")
        logged = mlflow.spark.log_model(
            pipeline,
            artifact_path="model",
            signature=signature,
            pip_requirements=["mlflow==3.6.0", "pyspark==3.5.8", "setuptools==80.9.0"],
        )
        registered = mlflow.register_model(logged.model_uri, REGISTERED_MODEL)

    registration = {"name": registered.name, "version": registered.version}
    summary["registered_model"] = registration
    summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return registration


def predict_online(spark: SparkSession, online: Path, model_path: Path) -> DataFrame:
    pipeline = PipelineModel.load(model_path.resolve().as_uri())
    return pipeline.transform(read_diabetes_csv(spark, online))


def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder.appName("BRFSS2015Diabetes")
        .master("local[4]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def train_notebook(offline: Path) -> None:
    import nbformat
    from nbclient import NotebookClient

    notebook = nbformat.read(PROJECT_DIR / "train_validate.ipynb", as_version=4)
    client = NotebookClient(
        notebook,
        timeout=1200,
        resources={"metadata": {"path": str(PROJECT_DIR)}},
        skip_cells_with_tag="online-example",
    )
    client.execute(env={**os.environ, "HW3_OFFLINE_CSV": str(offline.resolve())})
    summary = json.loads((ARTIFACTS / "results.json").read_text(encoding="utf-8"))
    for result in summary["candidates"]:
        print(f"{result['candidate']} validation F1: {result['f1']:.6f}")
    print(f"Selected {summary['best']['candidate']}. Model saved to {ARTIFACTS / 'best_model'}.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Train or apply the Spark diabetes classifier.")
    commands = parser.add_subparsers(dest="command", required=True)
    train_parser = commands.add_parser("train", help="Execute the training and validation notebook.")
    train_parser.add_argument("--offline", type=Path, default=PROJECT_DIR / "offline.csv")
    predict_parser = commands.add_parser("predict", help="Load the selected model and classify online.csv.")
    predict_parser.add_argument("--online", type=Path, default=PROJECT_DIR / "online.csv")
    args = parser.parse_args()

    if args.command == "train":
        train_notebook(args.offline)
        return

    spark = create_spark_session()
    try:
        predictions = predict_online(spark, args.online, ARTIFACTS / "best_model")
        predictions.groupBy("prediction").count().orderBy("prediction").show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
