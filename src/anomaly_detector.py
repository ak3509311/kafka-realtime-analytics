"""
Real-time anomaly detection using a Z-score per event type.

Each event value is compared with the mean and standard deviation of earlier
values of the same event type inside a lookback window. The baseline is kept in
Spark state as per-minute totals, so it survives restarts through checkpoints.
"""

import math

import pandas as pd

OUTPUT_SCHEMA = (
    "event_id string, event_type string, timestamp timestamp, value double, "
    "baseline_mean double, baseline_stddev double, zscore double"
)
STATE_SCHEMA = (
    "minutes array<long>, counts array<long>, sums array<double>, sum_squares array<double>"
)
UNITS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}


def parse_duration(text: str) -> int:
    """Convert a duration such as '1 hour' or '30 minutes' to seconds."""
    number, unit = text.split()
    return int(number) * UNITS[unit.rstrip("s")]


def baseline_stats(buckets: dict) -> tuple:
    """Return (count, mean, stddev) for {minute: [count, sum, sum_of_squares]}."""
    count = sum(b[0] for b in buckets.values())
    if count < 2:
        return count, 0.0, 0.0
    mean = sum(b[1] for b in buckets.values()) / count
    squares = sum(b[2] for b in buckets.values())
    variance = max(0.0, (squares - count * mean * mean) / (count - 1))
    return count, mean, math.sqrt(variance)


def score_events(buckets, events, threshold, lookback_seconds, min_events):
    """
    Score (epoch_seconds, value) pairs against the baseline.

    Returns (updated_buckets, [(index, mean, stddev, zscore), ...]). Anomalies are
    left out of the baseline so that they don't hide the ones that follow.
    """
    buckets = {minute: list(b) for minute, b in buckets.items()}
    anomalies = []

    for index, (seconds, value) in sorted(enumerate(events), key=lambda e: e[1][0]):
        oldest = (seconds - lookback_seconds) // 60
        recent = {m: b for m, b in buckets.items() if m >= oldest}
        count, mean, stddev = baseline_stats(recent)

        if count >= min_events and stddev > 0:
            zscore = (value - mean) / stddev
            if abs(zscore) >= threshold:
                anomalies.append((index, mean, stddev, zscore))
                continue

        bucket = buckets.setdefault(int(seconds // 60), [0, 0.0, 0.0])
        bucket[0] += 1
        bucket[1] += value
        bucket[2] += value * value

    if events:
        oldest = (max(e[0] for e in events) - lookback_seconds) // 60
        buckets = {m: b for m, b in buckets.items() if m >= oldest}
    return buckets, anomalies


class AnomalyDetector:
    def __init__(self, config: dict):
        settings = config.get("anomaly", {})
        self.threshold = float(settings.get("threshold", 3.0))
        self.lookback_seconds = parse_duration(settings.get("lookback_window", "1 hour"))
        self.min_events = int(settings.get("min_events", 30))

    def detect(self, events_df):
        """Return a stream of anomalous events from a stream of valid events."""
        # Spark workers need this module to run the function below
        events_df.sparkSession.sparkContext.addPyFile(__file__)

        threshold = self.threshold
        lookback_seconds = self.lookback_seconds
        min_events = self.min_events

        def update(key, batches, state):
            buckets = {}
            if state.exists:
                minutes, counts, sums, squares = state.get
                buckets = {
                    m: [c, s, q] for m, c, s, q in zip(minutes, counts, sums, squares)
                }

            rows = pd.concat(list(batches), ignore_index=True)
            events = [
                (ts.timestamp(), float(v)) for ts, v in zip(rows["timestamp"], rows["value"])
            ]
            buckets, anomalies = score_events(
                buckets, events, threshold, lookback_seconds, min_events
            )

            minutes = sorted(buckets)
            state.update((
                minutes,
                [buckets[m][0] for m in minutes],
                [buckets[m][1] for m in minutes],
                [buckets[m][2] for m in minutes],
            ))

            if anomalies:
                found = rows.iloc[[a[0] for a in anomalies]]
                yield pd.DataFrame({
                    "event_id": found["event_id"].values,
                    "event_type": key[0],
                    "timestamp": found["timestamp"].values,
                    "value": found["value"].values,
                    "baseline_mean": [a[1] for a in anomalies],
                    "baseline_stddev": [a[2] for a in anomalies],
                    "zscore": [a[3] for a in anomalies],
                })

        return (
            events_df
            .filter("value IS NOT NULL AND NOT isnan(value)")
            .select("event_id", "event_type", "timestamp", "value")
            .groupBy("event_type")
            .applyInPandasWithState(update, OUTPUT_SCHEMA, STATE_SCHEMA, "append", "NoTimeout")
        )
