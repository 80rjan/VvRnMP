"""Reads a Kafka topic from the beginning and writes every message (one JSON per line) to a file.

Stops when no new message has arrived for --idle seconds. Used to compare runs:
    uv run tools/dump_topic.py binance-candles-latest runs/candles-latest.jsonl
"""
import argparse
import os

from kafka import KafkaConsumer


def main():
    p = argparse.ArgumentParser()
    p.add_argument("topic")
    p.add_argument("out")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--idle", type=float, default=5.0)
    a = p.parse_args()

    consumer = KafkaConsumer(a.topic, bootstrap_servers=a.bootstrap, group_id=None,
                             auto_offset_reset="earliest", enable_auto_commit=False,
                             consumer_timeout_ms=int(a.idle * 1000))
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    n = 0
    with open(a.out, "w") as f:
        for msg in consumer:
            f.write(msg.value.decode("utf-8") + "\n")
            n += 1
    consumer.close()
    print(f"{a.topic}: {n} messages -> {a.out}")


if __name__ == "__main__":
    main()
