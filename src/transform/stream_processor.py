"""
Stream Processor - Medallion Architecture (Bronze -> Silver)
Reads raw JSON click/conversion events, joins them with a 1-hour watermark,
applies rule-based fraud detection, and writes to Delta Lake tables.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_timestamp, window, count, lit, when, expr
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)
import sys
import os

# ---------------------------------------------------------------------------
# Spark Session
# ---------------------------------------------------------------------------
def get_spark_session():
    """Create a SparkSession with Delta Lake support."""
    return (
        SparkSession.builder
        .appName("AdAttributionPipeline")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.1")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )

# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------
CLICK_SCHEMA = StructType([
    StructField("event_time", TimestampType()),
    StructField("ip_address", StringType()),
    StructField("campaign_id", StringType()),
    StructField("user_id", StringType()),
    StructField("ad_id", StringType()),
    StructField("browser", StringType()),
    StructField("os", StringType()),
])

CONVERSION_SCHEMA = StructType([
    StructField("event_time", TimestampType()),
    StructField("user_id", StringType()),
    StructField("ad_id", StringType()),
    StructField("value", DoubleType()),
    StructField("currency", StringType()),
])

# ---------------------------------------------------------------------------
# Bronze Layer  –  raw ingestion
# ---------------------------------------------------------------------------
def read_bronze_stream(spark, raw_path, schema):
    """Read raw JSON files as a streaming DataFrame and tag with ingest time."""
    return (
        spark.readStream
        .format("json")
        .schema(schema)
        .option("maxFilesPerTrigger", 2)
        .load(raw_path)
        .withColumn("ingest_timestamp", current_timestamp())
    )

# ---------------------------------------------------------------------------
# Fraud Detection  –  rule-based velocity check
# ---------------------------------------------------------------------------
def flag_fraud(df):
    """
    Adds an `is_suspected_fraud` boolean column.
    Rules:
      1. IP in a known-bad subnet  (10.0.0.*)
      2. Browser string is literally "Bot"
    """
    return df.withColumn(
        "is_suspected_fraud",
        when(col("ip_address").startswith("10.0.0"), lit(True))
        .when(col("browser") == "Bot", lit(True))
        .otherwise(lit(False))
    )

# ---------------------------------------------------------------------------
# Silver Layer  –  join + enrich
# ---------------------------------------------------------------------------
def build_silver(clicks_stream, conversions_stream):
    """
    Stream-stream join between clicks and conversions.
    Uses a 1-hour watermark on both sides to handle late data.
    Returns a streaming DataFrame with an `is_converted` label.
    """
    clicks_wm = (
        clicks_stream
        .withWatermark("event_time", "1 hour")
        .alias("click")
    )

    conversions_wm = (
        conversions_stream
        .withWatermark("event_time", "1 hour")
        .alias("conv")
    )

    # Join condition: same user + ad, conversion within 1 hour of click
    join_condition = expr("""
        click.user_id   = conv.user_id  AND
        click.ad_id     = conv.ad_id    AND
        conv.event_time >= click.event_time AND
        conv.event_time <= click.event_time + interval 1 hour
    """)

    joined = clicks_wm.join(conversions_wm, join_condition, "leftOuter")

    # Select and rename to avoid ambiguous columns
    result = joined.select(
        col("click.event_time").alias("click_time"),
        col("click.ip_address"),
        col("click.campaign_id"),
        col("click.user_id"),
        col("click.ad_id"),
        col("click.browser"),
        col("click.os"),
        col("click.ingest_timestamp"),
        col("conv.event_time").alias("conversion_time"),
        col("conv.value").alias("conversion_value"),
        col("conv.currency"),
    )

    # Add conversion label for ML
    result = result.withColumn(
        "is_converted",
        when(col("conversion_value").isNotNull(), 1.0).otherwise(0.0),
    )

    # Add fraud flag
    result = flag_fraud(result)

    return result

# ---------------------------------------------------------------------------
# Main  –  orchestrate the pipeline
# ---------------------------------------------------------------------------
def main():
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    base = os.path.dirname(os.path.abspath(__file__))
    data_root = os.path.join(base, "..", "..", "data", "raw")
    clicks_path = os.path.join(data_root, "clicks")
    conversions_path = os.path.join(data_root, "conversions")

    print("=" * 60)
    print("  Ad Attribution Pipeline  –  Streaming Started")
    print(f"  Clicks path      : {clicks_path}")
    print(f"  Conversions path : {conversions_path}")
    print("=" * 60)

    # Bronze
    clicks_stream = read_bronze_stream(spark, clicks_path, CLICK_SCHEMA)
    conversions_stream = read_bronze_stream(spark, conversions_path, CONVERSION_SCHEMA)

    # Silver
    silver_df = build_silver(clicks_stream, conversions_stream)

    # Write Silver to Delta (or console for quick verification)
    query = (
        silver_df.writeStream
        .format("console")          # Change to "delta" for production
        .outputMode("append")
        .option("truncate", False)
        .option("checkpointLocation", "/tmp/delta-checkpoints/silver")
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
