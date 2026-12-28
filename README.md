# Kafka Real-Time Analytics Engine

A real-time stream processing application using **Apache Kafka** and **PySpark Structured Streaming**. Processes events in real-time, computes sliding window aggregations, and detects anomalies.

![Python](https://img.shields.io/badge/Python-3.9+-blue)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.6-black)
![Spark](https://img.shields.io/badge/Spark%20Streaming-3.5-orange)
![Docker](https://img.shields.io/badge/Docker-Compose-blue)

## Features

- **Real-time ingestion** from Kafka topics via Structured Streaming
- **Sliding window aggregations** (1min, 5min, 15min windows)
- **Anomaly detection** with a Z-score per event type, against a rolling 1 hour baseline kept in Spark state
- **Multi-topic support**
- **Required-field checks** on incoming JSON events, with invalid events sent to a dead letter stream
- **Output sinks**: Kafka, Console or Parquet, set per stream
- **Dockerized** Kafka + Zookeeper for local development
- **Checkpointing** so streams resume after a restart

## Architecture

```
 Producers          Kafka Cluster          Stream Processor           Sinks
┌─────────┐      ┌──────────────┐      ┌──────────────────┐     ┌──────────┐
│ Events  │─────▶│ Raw Topic    │─────▶│ Schema Validation│────▶│ Parquet  │
│ API     │      │              │      │ Window Aggregation│    │ Kafka Out│
│ Sensors │      │ Dead Letter  │◀─────│ Anomaly Detection │    │ Console  │
└─────────┘      └──────────────┘      └──────────────────┘     └──────────┘
```

## Quick Start

```bash
# Start Kafka locally
docker-compose -f docker/docker-compose.yml up -d

# Install dependencies
pip install -r requirements.txt

# Produce sample events
python src/producer.py --topic events --rate 100

# In a second terminal, run the stream processor (includes anomaly detection).
# Match the package version to your PySpark version.
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    src/stream_processor.py --config config/streaming_config.yaml

# Run the tests (no Kafka needed)
pytest tests/ -v
```

## Project Structure

```
├── src/
│   ├── stream_processor.py     # Main streaming application
│   ├── producer.py             # Sample event producer
│   ├── anomaly_detector.py     # Real-time anomaly detection
│   ├── window_aggregator.py    # Sliding window computations
│   ├── schema_validator.py     # JSON schema enforcement
│   └── sink_writer.py          # Output sink management
├── config/
│   └── streaming_config.yaml
├── docker/
│   └── docker-compose.yml
├── tests/
│   ├── conftest.py
│   └── test_anomaly_detector.py
├── requirements.txt
└── README.md
```

## Configuration

```yaml
kafka:
  bootstrap_servers: localhost:9092
  input_topics: [events, sensors]
  consumer_group: analytics-engine
  output_topic: processed-events

processing:
  windows: [1m, 5m, 15m]
  watermark: "10 seconds"
  checkpoint_path: /tmp/checkpoints/

anomaly:
  method: zscore
  threshold: 3.0          # flag values 3 standard deviations from the mean
  lookback_window: "1 hour"
  min_events: 30          # events needed before anything is flagged

sinks:                    # console, kafka or parquet
  aggregated: console
  anomalies: console
  valid_events: console
  dead_letter: console
```

## How anomaly detection works

1. Each event value is compared with the mean and standard deviation of earlier values of the same event type in the last hour.
2. If it is 3 or more standard deviations away, it goes to the `anomalies` stream with its Z-score.
3. Flagged values are left out of the baseline, so one spike does not hide the next.

With a threshold of 3, about 0.3% of normal values are flagged too. Raise it for fewer false alerts.

## Tech Stack

- **Apache Kafka 3.6** — distributed event streaming
- **PySpark Structured Streaming** — stream processing
- **Docker Compose** — local Kafka cluster
- **Python 3.9+** — application logic
- **Java 17** — needed by Spark 3.5

## License

MIT
