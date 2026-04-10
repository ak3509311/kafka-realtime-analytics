"""Real-time anomaly detection using Z-score on streaming windows."""

import argparse
import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


class AnomalyDetector:
    def __init__(self, config: dict):
        self.threshold = config.get("anomaly", {}).get("threshold", 3.0)
        self.lookback = config.get("anomaly", {}).get("lookback_window", "1 hour")

    def detect(self, windowed_df):
        return (
            windowed_df
            .filter(F.col("stddev_value") > 0)
            .withColumn(
                "zscore",
                F.abs((F.col("avg_value") - F.col("total_value") / F.col("event_count")) / F.col("stddev_value"))
            )
            .withColumn(
                "is_anomaly",
                F.col("event_count") > (F.col("avg_value") + self.threshold * F.col("stddev_value"))
            )
            .filter(F.col("is_anomaly"))
            .select(
                "window_start", "window_end", "event_type",
                "event_count", "avg_value", "stddev_value", "zscore"
            )
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    args = parser.parse_args()
    with open(args.config) as f:
        config = yaml.safe_load(f)
    print(f"Anomaly detector initialized with threshold={config.get('anomaly', {}).get('threshold', 3.0)}")
