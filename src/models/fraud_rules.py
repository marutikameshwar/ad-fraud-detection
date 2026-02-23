"""
Fraud Detection  –  Rule-Based Velocity Checks
Modular functions for identifying suspicious IPs.
"""
from pyspark.sql.functions import col, count, window, lit, when


def get_high_velocity_ips(df, threshold=50, window_duration="1 minute"):
    """
    Identify IPs that exceed `threshold` clicks within `window_duration`.

    Parameters
    ----------
    df : pyspark.sql.DataFrame
        Must contain columns: event_time (TimestampType), ip_address (StringType)
    threshold : int
        Maximum acceptable clicks per window.
    window_duration : str
        Spark window duration string, e.g. "1 minute", "5 minutes".

    Returns
    -------
    DataFrame with columns: ip_address, window, click_count
    """
    return (
        df
        .groupBy(window(col("event_time"), window_duration), col("ip_address"))
        .agg(count("*").alias("click_count"))
        .filter(col("click_count") > threshold)
        .select("ip_address", "window", "click_count")
    )


def flag_fraud_static(df):
    """
    Apply static rule-based fraud flags.
    Returns the DataFrame with an added `is_suspected_fraud` column.

    Rules
    -----
    1. IP in subnet 10.0.0.*   →  suspected fraud
    2. Browser == "Bot"        →  suspected fraud
    """
    return df.withColumn(
        "is_suspected_fraud",
        when(col("ip_address").startswith("10.0.0"), lit(True))
        .when(col("browser") == "Bot", lit(True))
        .otherwise(lit(False))
    )
