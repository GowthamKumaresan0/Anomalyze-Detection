# OutputConsumer.py
# Consumes detected anomalies from Kafka 'anomalies' topic (Windows & Cross-Platform)

import json
import os
import signal
import sys
from kafka import KafkaConsumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
TOPIC = os.getenv("ANOMALIES_TOPIC", "anomalies")

def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        auto_offset_reset="earliest",
        consumer_timeout_ms=1000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    running = True
    def _stop(signum, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _stop)

    print(f"Consuming from '{TOPIC}' on {BOOTSTRAP} (Press Ctrl+C to stop)...")
    while running:
        try:
            for msg in consumer:
                if not running:
                    break
                val = msg.value
                status = "ANOMALY" if val.get("is_anomaly") else "NORMAL"
                score = val.get("anomaly_prob", val.get("score", 0.0))
                print(f"[{val.get('timestamp')}] [{status}] (score={score:.4f}) key={val.get('source_key')} | raw='{val.get('raw_log')}' -> template='{val.get('template')}'")
        except KeyboardInterrupt:
            running = False

    consumer.close()
    print("OutputConsumer stopped.")

if __name__ == "__main__":
    main()
