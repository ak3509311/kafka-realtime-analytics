"""
Kafka Stream Processor — Real-time event processing with Structured Streaming.
"""

import argparse
import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

from anomaly_detector import AnomalyDetector
from schema_validator import SchemaValidator
from window_aggregator import WindowAggregator
from sink_writer import SinkWriter


class StreamProcessor:
    """Main streaming application that reads from Kafka, processes, and writes to sinks."""

    EVENT_SCHEMA = StructType([
        StructField("event_id", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("source", StringType(), True),
        StructField("value", DoubleType(), True),
        StructField("timestamp", TimestampType(), False),
        StructField("metadata", StringType(), True),
    ])

    def __init__(self, config: dict):
        self.config = config
        self.spark = self._create_spark_session()
        self.validator = SchemaValidator(self.EVENT_SCHEMA)
        self.aggregator = WindowAggregator(config.get("processing", {}))
        self.detector = AnomalyDetector(config)
        self.sink = SinkWriter(config)

    def _create_spark_session(self) -> SparkSession:
        return (
            SparkSession.builder
            .appName("KafkaStreamProcessor")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.streaming.stopGracefullyOnShutdown", "true")
            .getOrCreate()
        )

    def run(self):
        """Start the streaming pipeline."""
        kafka_config = self.config.get("kafka", {})

        raw_stream = (
            self.spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", kafka_config.get("bootstrap_servers", "localhost:9092"))
            .option("subscribe", ",".join(kafka_config.get("input_topics", ["events"])))
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
        )

        parsed = self._parse_events(raw_stream)
        valid_events, invalid_events = self.validator.validate_stream(parsed)

        watermark_delay = self.config.get("processing", {}).get("watermark", "10 seconds")
        watermarked = valid_events.withWatermark("timestamp", watermark_delay)

        aggregated = self.aggregator.compute(watermarked)

        anomalies = self.detector.detect(valid_events)

        self.sink.write_stream(aggregated, "aggregated")
        self.sink.write_stream(anomalies, "anomalies", output_mode="append")
        self.sink.write_stream(valid_events, "valid_events")
        self.sink.write_stream(invalid_events, "dead_letter")

        self.spark.streams.awaitAnyTermination()

    def _parse_events(self, raw_stream):
        """Parse Kafka messages from JSON."""
        return (
            raw_stream
            .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)", "timestamp AS kafka_timestamp")
            .select(
                F.from_json(F.col("value"), self.EVENT_SCHEMA).alias("data"),
                F.col("kafka_timestamp"),
            )
            .select("data.*", "kafka_timestamp")
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    args = parser.parse_args()

    with open(args.config) as f:
        config = yaml.safe_load(f)

    processor = StreamProcessor(config)
    processor.run()


if __name__ == "__main__":
    main()
