from pathlib import Path

from pyspark.ml.feature import VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, StructField, StructType


TARGET = "Diabetes_binary"
FEATURES = [
    "HighBP", "HighChol", "CholCheck", "BMI", "Smoker", "Stroke",
    "HeartDiseaseorAttack", "PhysActivity", "Fruits", "Veggies",
    "HvyAlcoholConsump", "AnyHealthcare", "NoDocbcCost", "GenHlth",
    "MentHlth", "PhysHlth", "DiffWalk", "Sex", "Age", "Education", "Income",
]


def read_diabetes_csv(spark: SparkSession, path: str | Path) -> DataFrame:
    schema = StructType([StructField(name, DoubleType()) for name in [TARGET, *FEATURES]])
    return (
        spark.read.schema(schema)
        .options(header=True, enforceSchema=False, mode="FAILFAST")
        .csv(Path(path).resolve().as_uri())
        .withColumnRenamed(TARGET, "label")
    )


def feature_assembler() -> VectorAssembler:
    return VectorAssembler(inputCols=FEATURES, outputCol="features")


def transform_diabetes(spark: SparkSession, path: str | Path) -> DataFrame:
    """Read either split and return a Spark DataFrame with label and features."""
    return feature_assembler().transform(read_diabetes_csv(spark, path))
