"""
Window Aggregator — Sliding window computations for streaming data.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


class WindowAggregator:
    """Computes sliding window aggregations on streaming DataFrames."""

    WINDOW_DURATIONS = {
        "1m": "1 minute",
        "5m": "5 minutes",
        "15m": "15 minutes",
        "1h": "1 hour",
    }

    def __init__(self, config: dict):
        self.windows = config.get("windows", ["5m"])
        self.slide_ratio = config.get("slide_ratio", 0.5)

    def compute(self, df: DataFrame) -> DataFrame:
        """Compute aggregations across all configured windows."""
        result = None

        for window_key in self.windows:
            duration = self.WINDOW_DURATIONS.get(window_key, window_key)
            slide = self._calc_slide(duration)

            windowed = (
                df.groupBy(
                    F.window("timestamp", duration, slide),
                    "event_type",
                )
                .agg(
                    F.count("*").alias("event_count"),
                    F.avg("value").alias("avg_value"),
                    F.sum("value").alias("total_value"),
                    F.min("value").alias("min_value"),
                    F.max("value").alias("max_value"),
                    F.stddev("value").alias("stddev_value"),
                    F.approx_count_distinct("event_id").alias("unique_events"),
                )
                .withColumn("window_duration", F.lit(window_key))
                .select(
                    F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"),
                    "event_type",
                    "window_duration",
                    "event_count",
                    "avg_value",
                    "total_value",
                    "min_value",
                    "max_value",
                    "stddev_value",
                    "unique_events",
                )
            )

            result = windowed if result is None else result.union(windowed)

        return result

    def _calc_slide(self, duration: str) -> str:
        parts = duration.split()
        num = int(parts[0])
        unit = parts[1]
        slide_num = max(1, int(num * self.slide_ratio))
        return f"{slide_num} {unit}"
