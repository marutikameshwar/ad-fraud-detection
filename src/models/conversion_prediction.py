"""
Conversion Prediction Model  –  Logistic Regression (Spark MLlib)
Trains on Silver-layer data to predict whether a click will convert.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import when, col
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler, StringIndexer, OneHotEncoder
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml import Pipeline
import sys


def get_spark():
    return (
        SparkSession.builder
        .appName("ConversionPredictionModel")
        .master("local[*]")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )


def create_demo_data(spark):
    """Generate a small demo dataset so the model can be trained without
    the full streaming pipeline having run first."""
    from pyspark.sql.types import (
        StructType, StructField, StringType, DoubleType, IntegerType
    )
    import random

    schema = StructType([
        StructField("campaign_id", StringType()),
        StructField("browser", StringType()),
        StructField("os", StringType()),
        StructField("is_suspected_fraud", IntegerType()),
        StructField("is_converted", DoubleType()),
    ])

    browsers = ["Chrome", "Firefox", "Safari", "Edge"]
    oss = ["Windows", "MacOS", "Linux", "iOS", "Android"]
    campaigns = ["cmp_1", "cmp_2", "cmp_3"]

    rows = []
    for _ in range(500):
        fraud = 1 if random.random() < 0.08 else 0
        converted = 0.0
        if not fraud and random.random() < 0.12:
            converted = 1.0
        rows.append((
            random.choice(campaigns),
            random.choice(browsers),
            random.choice(oss),
            fraud,
            converted,
        ))

    return spark.createDataFrame(rows, schema)


def train_conversion_model():
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    # ------- Load Data -------
    print("\n" + "=" * 60)
    print("  Loading data for Conversion Prediction Model")
    print("=" * 60)

    data = create_demo_data(spark)
    print(f"  Rows: {data.count()}")
    data.groupBy("is_converted").count().show()

    # ------- Feature Engineering -------
    campaign_idx = StringIndexer(inputCol="campaign_id",
                                 outputCol="campaign_idx",
                                 handleInvalid="keep")
    browser_idx = StringIndexer(inputCol="browser",
                                outputCol="browser_idx",
                                handleInvalid="keep")
    os_idx = StringIndexer(inputCol="os",
                           outputCol="os_idx",
                           handleInvalid="keep")

    encoder = OneHotEncoder(
        inputCols=["campaign_idx", "browser_idx", "os_idx"],
        outputCols=["campaign_vec", "browser_vec", "os_vec"],
    )

    assembler = VectorAssembler(
        inputCols=["campaign_vec", "browser_vec", "os_vec",
                    "is_suspected_fraud"],
        outputCol="features",
    )

    lr = LogisticRegression(
        featuresCol="features",
        labelCol="is_converted",
        maxIter=20,
    )

    pipeline = Pipeline(stages=[
        campaign_idx, browser_idx, os_idx, encoder, assembler, lr
    ])

    # ------- Train / Test Split -------
    train_df, test_df = data.randomSplit([0.8, 0.2], seed=42)

    # ------- Fit -------
    print("\n  Training Logistic Regression model …")
    model = pipeline.fit(train_df)

    # ------- Evaluate -------
    predictions = model.transform(test_df)
    evaluator = BinaryClassificationEvaluator(
        labelCol="is_converted", metricName="areaUnderROC"
    )
    auc = evaluator.evaluate(predictions)

    lr_model = model.stages[-1]
    print("\n" + "-" * 60)
    print(f"  Model AUC-ROC  : {auc:.4f}")
    print(f"  Coefficients   : {lr_model.coefficients}")
    print(f"  Intercept      : {lr_model.intercept:.4f}")
    print("-" * 60)

    # ------- Show sample predictions -------
    print("\n  Sample Predictions:")
    predictions.select(
        "campaign_id", "browser", "os",
        "is_suspected_fraud", "is_converted", "prediction", "probability"
    ).show(10, truncate=False)

    # ------- Save -------
    model.write().overwrite().save("models/log_reg_conversion")
    print("  Model saved to: models/log_reg_conversion")
    print("=" * 60 + "\n")

    spark.stop()


if __name__ == "__main__":
    train_conversion_model()
