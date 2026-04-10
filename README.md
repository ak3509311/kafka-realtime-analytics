# Kafka Real-Time Analytics Engine

A real-time stream processing application using **Apache Kafka** and **PySpark Structured Streaming**. Processes events in real-time, computes sliding window aggregations, and detects anomalies.

![Python](https://img.shields.io/badge/Python-3.9+-blue)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.6-black)
![Spark](https://img.shields.io/badge/Spark%20Streaming-3.5-orange)
![Docker](https://img.shields.io/badge/Docker-Compose-blue)

## Features

- **Real-time ingestion** from Kafka topics via Structured Streaming
- **Sliding window aggregations** (1min, 5min, 15min windows)
- **Anomaly detection** using statistical thresholds (Z-score based)
- **Multi-topic support** with configurable consumers
- **JSON schema validation** on incoming events
- **Output sinks**: Kafka, Console, Parquet, JDBC
- **Dockerized** Kafka + Zookeeper for local development
- **Checkpointing** for fault-tolerant exactly-once processing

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

# Run the stream processor
python src/stream_processor.py --config config/streaming_config.yaml

# Run anomaly detector
python src/anomaly_detector.py --config config/streaming_config.yaml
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
  threshold: 3.0
  lookback_window: "1 hour"
```

## Tech Stack

- **Apache Kafka 3.6** — distributed event streaming
- **PySpark Structured Streaming** — stream processing
- **Docker Compose** — local Kafka cluster
- **Python 3.9+** — application logic

## License

MIT
