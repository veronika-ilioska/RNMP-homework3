from pyspark.ml.feature import VectorAssembler

FEATURES = [
    "HighBP", "HighChol", "CholCheck", "BMI", "Smoker", "Stroke",
    "HeartDiseaseorAttack", "PhysActivity", "Fruits", "Veggies",
    "HvyAlcoholConsump", "AnyHealthcare", "NoDocbcCost", "GenHlth",
    "MentHlth", "PhysHlth", "DiffWalk", "Sex", "Age", "Education", "Income"
]


def read_diabetes_csv(spark, path):
    df = spark.read.csv(path, header=True, inferSchema=True)

    return df.withColumnRenamed("Diabetes_binary", "label")


def feature_assembler():
    return VectorAssembler(
        inputCols=FEATURES,
        outputCol="features"
    )


def transform_diabetes(df):
    return feature_assembler().transform(df)