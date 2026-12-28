"""Tests for the anomaly detector, including a run through Spark streaming."""

import json
import random
from datetime import datetime, timedelta, timezone

import pytest

from anomaly_detector import AnomalyDetector, parse_duration, score_events

HOUR = 3600


def normal_events(n=100, start=0):
    rng = random.Random(7)
    return [(start + i, rng.gauss(100, 5)) for i in range(n)]


def test_parse_duration():
    assert parse_duration("1 hour") == 3600
    assert parse_duration("30 minutes") == 1800


def test_normal_values_are_not_flagged():
    _, anomalies = score_events({}, normal_events(), 5.0, HOUR, 30)
    assert anomalies == []


def test_spike_and_drop_are_flagged():
    events = normal_events() + [(100, 300.0), (101, -100.0)]
    _, anomalies = score_events({}, events, 5.0, HOUR, 30)
    assert [a[0] for a in anomalies] == [100, 101]
    assert anomalies[0][3] > 0 > anomalies[1][3]


def test_nothing_is_flagged_before_the_baseline_is_ready():
    _, anomalies = score_events({}, [(0, 100.0), (1, 101.0), (2, 9999.0)], 3.0, HOUR, 30)
    assert anomalies == []


def test_anomalies_stay_out_of_the_baseline():
    buckets, _ = score_events({}, normal_events() + [(100, 300.0)], 5.0, HOUR, 30)
    assert sum(b[0] for b in buckets.values()) == 100


def test_old_history_expires():
    buckets, _ = score_events({}, normal_events(), 5.0, HOUR, 30)
    buckets, anomalies = score_events(buckets, [(3 * HOUR, 300.0)], 5.0, HOUR, 30)
    assert anomalies == []
    assert sum(b[0] for b in buckets.values()) == 1


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_stream_keeps_its_baseline_between_batches(spark, tmp_path):
    """Batch 1 builds the baseline. Batch 2 holds one spike and one invalid event."""
    from pyspark.sql import functions as F

    from schema_validator import SchemaValidator
    from stream_processor import StreamProcessor

    start = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def event(event_id, seconds, value):
        return json.dumps({
            "event_id": event_id,
            "event_type": "purchase",
            "source": "web",
            "value": value,
            "timestamp": (start + timedelta(seconds=seconds)).isoformat(),
        })

    source = tmp_path / "in"
    source.mkdir()

    def run():
        raw = spark.readStream.format("text").load(str(source)).select(
            F.lit(None).cast("string").alias("key"),
            F.col("value"),
            F.current_timestamp().alias("timestamp"),
        )
        parsed = StreamProcessor._parse_events(StreamProcessor, raw)
        valid, _ = SchemaValidator(StreamProcessor.EVENT_SCHEMA).validate_stream(parsed)
        detector = AnomalyDetector({"anomaly": {"threshold": 5.0, "min_events": 30}})
        query = (
            detector.detect(valid)
            .writeStream.format("parquet")
            .option("path", str(tmp_path / "out"))
            .option("checkpointLocation", str(tmp_path / "checkpoint"))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()

    (source / "1.txt").write_text(
        "\n".join(event(f"n{i}", s, v) for i, (s, v) in enumerate(normal_events()))
    )
    run()
    (source / "2.txt").write_text("\n".join([event("spike", 120, 300.0), "not json"]))
    run()

    found = spark.read.parquet(str(tmp_path / "out")).collect()
    assert [r.event_id for r in found] == ["spike"]
    assert found[0].zscore > 5
    assert found[0].baseline_mean == pytest.approx(100, abs=2)
