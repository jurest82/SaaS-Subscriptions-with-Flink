import os
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

SCHEMA_PATH = Path(
    os.environ.get('SCHEMA_PATH', '/app/contracts/avro/membership_event.avsc'))
TOPIC = 'membership_events'
COUNTRIES = ['CO', 'MX', 'DO']
SEGMENTS = ['pyme', 'contador']
EVENT_TYPES = ['purchase', 'upgrade', 'downgrade', 'churn']
PLANS = ['emprendedor', 'pyme', 'pro', 'plus']
CUSTOMERS = 100_000
TICK_SECONDS = 0.01


def build_event(rng=random):
    event_type = rng.choice(EVENT_TYPES)
    return {
        'event_id': str(uuid.uuid4()),
        'event_time': datetime.now(timezone.utc),
        'customer_id': f'C{rng.randrange(CUSTOMERS):06d}',
        'country': rng.choice(COUNTRIES),
        'segment': rng.choice(SEGMENTS),
        'event_type': event_type,
        'plan_id': None if event_type == 'churn' else rng.choice(PLANS)
    }


def run(rate, duration, producer, serializer):
    per_tick = max(1, round(rate * TICK_SECONDS))
    context = SerializationContext(TOPIC, MessageField.VALUE)
    start = time.monotonic()
    sent = 0
    tick = 0
    while time.monotonic() - start < duration:
        for _ in range(per_tick):
            event = build_event()
            producer.produce(TOPIC,
                             key=event['customer_id'],
                             value=serializer(event, context))
            sent += 1
        producer.poll(0)
        tick += 1
        if tick % 1000 == 0:
            print(f'{sent} events sent', flush=True)
        delay = start + tick * TICK_SECONDS - time.monotonic()
        if delay > 0:
            time.sleep(delay)
    producer.flush(60)
    elapsed = time.monotonic() - start
    print(f'Sent {sent} events in {elapsed:.1f}s: {sent / elapsed:.0f}/s')


def main():
    registry = SchemaRegistryClient({
        'url':
            os.environ.get('SCHEMA_REGISTRY_URL', 'http://schema-registry:8081')
    })
    serializer = AvroSerializer(registry,
                                SCHEMA_PATH.read_text(encoding='utf-8'))
    producer = Producer({
        'bootstrap.servers':
            os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092'),
        'linger.ms':
            20
    })
    run(int(os.environ.get('LOAD_RATE', '3000')),
        int(os.environ.get('LOAD_DURATION', '300')), producer, serializer)


if __name__ == '__main__':
    main()
