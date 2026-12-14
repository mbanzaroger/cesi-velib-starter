#!/usr/bin/env python3
"""Preuve de réception Kafka : lit quelques messages du topic et affiche les offsets.

    python scripts/check_kafka.py              # 5 messages de velib-stations
    python scripts/check_kafka.py -n 3 -t velib-station-info
"""

import argparse
import json
import os
import sys

from confluent_kafka import Consumer, TopicPartition

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("-t", "--topic", default=os.getenv("KAFKA_TOPIC_STATUS", "velib-stations"))
    parser.add_argument("-n", "--count", type=int, default=5)
    args = parser.parse_args()

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": "velib-check",           # groupe dédié, n'interfère pas avec Spark
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
    })

    metadata = consumer.list_topics(args.topic, timeout=10)
    topic_meta = metadata.topics.get(args.topic)
    if topic_meta is None or topic_meta.error is not None:
        print(f"Topic {args.topic!r} introuvable sur {bootstrap}")
        return 1

    total = 0
    print(f"Topic {args.topic} — {len(topic_meta.partitions)} partition(s)")
    for pid in sorted(topic_meta.partitions):
        low, high = consumer.get_watermark_offsets(TopicPartition(args.topic, pid), timeout=10)
        total += high - low
        print(f"  partition {pid} : offsets {low} → {high}  ({high - low} messages)")
    print(f"Total conservé dans le topic : {total} messages\n")

    # Lecture des derniers messages de chaque partition.
    per_partition = max(1, args.count // len(topic_meta.partitions) + 1)
    assignments = []
    for pid in topic_meta.partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition(args.topic, pid), timeout=10)
        assignments.append(TopicPartition(args.topic, pid, max(low, high - per_partition)))
    consumer.assign(assignments)

    shown = 0
    while shown < args.count:
        msg = consumer.poll(5)
        if msg is None:
            break
        if msg.error():
            print("Erreur :", msg.error())
            continue
        value = json.loads(msg.value())
        print(f"[p{msg.partition()} @{msg.offset()}] key={msg.key().decode()}")
        print(json.dumps(value, ensure_ascii=False, indent=2))
        shown += 1
    consumer.close()
    if shown == 0:
        print("Aucun message lu : le producteur a-t-il publié ?")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
