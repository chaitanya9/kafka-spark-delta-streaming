"""Kafka producer for the clickstream topic.

  python src/producer.py --dry-run          # print events, no Kafka needed
  python src/producer.py --brokers localhost:9092 --topic clickstream
Key = user_id, so all events for a user land on one partition (ordering
per user). Idempotent producer + acks=all for at-least-once delivery;
exactly-once effect is handled downstream by dedup on event_id.
"""
import argparse, json, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from local_simulator import generate_stream  # noqa: E402

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--brokers", default="localhost:9092")
    ap.add_argument("--topic", default="clickstream")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    events = generate_stream()
    if args.dry_run:
        for e in events[:5]:
            print(json.dumps(e))
        print(f"... {len(events)} events total (dry run, nothing sent)")
        return
    from kafka import KafkaProducer  # kafka-python, only needed for real sends
    producer = KafkaProducer(
        bootstrap_servers=args.brokers, acks="all", retries=5,
        enable_idempotence=True,
        value_serializer=lambda v: json.dumps(v).encode(),
        key_serializer=lambda k: k.encode())
    for e in events:
        producer.send(args.topic, key=str(e.get("user_id", "unknown")), value=e)
    producer.flush()
    print(f"Sent {len(events)} events to {args.topic}")

if __name__ == "__main__":
    main()
