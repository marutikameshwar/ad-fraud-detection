"""
Unit Tests for Transformation Logic and Fraud Rules
Runs with: python -m pytest tests/ -v
"""
import unittest
import sys
import os

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, DoubleType
)
from pyspark.sql.functions import col

from src.models.fraud_rules import flag_fraud_static, get_high_velocity_ips


class SparkTestBase(unittest.TestCase):
    """Shared Spark session for all tests."""

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("UnitTests")
            .master("local[2]")
            .config("spark.pyspark.python", sys.executable)
            .config("spark.pyspark.driver.python", sys.executable)
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()


class TestFraudRules(SparkTestBase):
    """Test the rule-based fraud detection functions."""

    def test_flag_fraud_bad_ip(self):
        """IPs starting with 10.0.0 should be flagged."""
        data = [
            ("2024-01-01 10:00:00", "10.0.0.5", "Chrome"),
            ("2024-01-01 10:00:01", "192.168.1.1", "Firefox"),
        ]
        df = self.spark.createDataFrame(data, ["event_time", "ip_address", "browser"])
        result = flag_fraud_static(df).collect()

        self.assertTrue(result[0]["is_suspected_fraud"])
        self.assertFalse(result[1]["is_suspected_fraud"])

    def test_flag_fraud_bot_browser(self):
        """Browser == 'Bot' should be flagged."""
        data = [
            ("2024-01-01 10:00:00", "8.8.8.8", "Bot"),
            ("2024-01-01 10:00:01", "8.8.4.4", "Safari"),
        ]
        df = self.spark.createDataFrame(data, ["event_time", "ip_address", "browser"])
        result = flag_fraud_static(df).collect()

        self.assertTrue(result[0]["is_suspected_fraud"])
        self.assertFalse(result[1]["is_suspected_fraud"])

    def test_high_velocity_ips(self):
        """IPs with > threshold clicks in a window should be returned."""
        # Create 60 clicks from same IP in 1 minute
        rows = [
            ("2024-01-01 10:00:00", "1.2.3.4") for _ in range(60)
        ] + [
            ("2024-01-01 10:00:00", "5.6.7.8")  # only 1 click
        ]
        schema = StructType([
            StructField("event_time", StringType()),
            StructField("ip_address", StringType()),
        ])
        df = self.spark.createDataFrame(rows, schema)
        df = df.withColumn("event_time", col("event_time").cast(TimestampType()))

        result = get_high_velocity_ips(df, threshold=50, window_duration="1 minute")
        fraud_ips = [r["ip_address"] for r in result.collect()]

        self.assertIn("1.2.3.4", fraud_ips)
        self.assertNotIn("5.6.7.8", fraud_ips)


class TestSchemas(SparkTestBase):
    """Test that schema definitions are valid."""

    def test_click_schema_fields(self):
        from src.transform.stream_processor import CLICK_SCHEMA
        field_names = [f.name for f in CLICK_SCHEMA.fields]
        self.assertIn("event_time", field_names)
        self.assertIn("ip_address", field_names)
        self.assertIn("user_id", field_names)
        self.assertIn("ad_id", field_names)

    def test_conversion_schema_fields(self):
        from src.transform.stream_processor import CONVERSION_SCHEMA
        field_names = [f.name for f in CONVERSION_SCHEMA.fields]
        self.assertIn("event_time", field_names)
        self.assertIn("user_id", field_names)
        self.assertIn("value", field_names)


if __name__ == "__main__":
    unittest.main()
