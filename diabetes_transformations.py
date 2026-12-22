import csv
from pathlib import Path

from pyspark.ml.feature import VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, LongType, StructField, StructType

from diabetes_schema import FEATURES, RECORD_ID, TARGET


def read_diabetes_csv(spark: SparkSession, path: str | Path) -> DataFrame:
    path = Path(path).resolve()
    with path.open(newline="", encoding="utf-8-sig") as source:
        columns = next(csv.reader(source), [])
    if columns not in ([TARGET, *FEATURES], [RECORD_ID, TARGET, *FEATURES]):
        raise ValueError(f"Unexpected diabetes CSV header in {path}: {columns}")
    schema = StructType([
        StructField(name, LongType() if name == RECORD_ID else DoubleType()) for name in columns
    ])
    return (
        spark.read.schema(schema)
        .options(header=True, enforceSchema=False, mode="FAILFAST")
        .csv(path.as_uri())
        .withColumnRenamed(TARGET, "label")
    )


def feature_assembler() -> VectorAssembler:
    return VectorAssembler(inputCols=FEATURES, outputCol="features")


def transform_diabetes(spark: SparkSession, path: str | Path) -> DataFrame:
    """Read either split and return a Spark DataFrame with label and features."""
    return feature_assembler().transform(read_diabetes_csv(spark, path))
