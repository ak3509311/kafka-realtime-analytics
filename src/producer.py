"""Sample event producer for testing."""

import argparse
import json
import time
import random
import uuid
from datetime import datetime
from kafka import KafkaProducer


def create_event():
    event_types = ["transaction", "login", "page_view", "purchase", "error"]
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": random.choice(event_types),
        "source": random.choice(["web", "mobile", "api"]),
        "value": round(random.gauss(100, 30), 2),
        "timestamp": datetime.utcnow().isoformat(),
        "metadata": json.dumps({"region": random.choice(["US", "EU", "MENA"])}),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default="events")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--rate", type=int, default=10, help="Events per second")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Producing to '{args.topic}' at {args.rate} events/sec...")
    try:
        while True:
            for _ in range(args.rate):
                event = create_event()
                producer.send(args.topic, value=event)
            producer.flush()
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopped.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
