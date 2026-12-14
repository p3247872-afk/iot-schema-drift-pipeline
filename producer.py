"""Publish simulated drifting telemetry to Kafka:  python producer.py --messages 200"""
import argparse
import time

from kafka import KafkaProducer

from pipeline.simulator import generate_messages

ap = argparse.ArgumentParser()
ap.add_argument("--topic", default="iot-telemetry")
ap.add_argument("--bootstrap", default="localhost:9092")
ap.add_argument("--messages", type=int, default=200)
ap.add_argument("--delay", type=float, default=0.05)
a = ap.parse_args()
p = KafkaProducer(bootstrap_servers=a.bootstrap)
for payload in generate_messages(a.messages):
    p.send(a.topic, payload)
    time.sleep(a.delay)
p.flush()
print("published", a.messages, "messages")
