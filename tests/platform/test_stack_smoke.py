import json
import statistics
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from urllib.request import urlopen

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import ConfigResource
from confluent_kafka.schema_registry.avro import (AvroDeserializer,
                                                  AvroSerializer)
from confluent_kafka.serialization import MessageField, SerializationContext

from conftest import BOOTSTRAP_SERVERS, FLINK_REST_URL, end_offsets

SCHEMA_PATH = (Path(__file__).resolve().parents[2] / 'src' / 'contracts' /
               'avro' / 'membership_event.avsc')
INPUT_TOPIC = 'membership_events'
OUTPUT_TOPIC = 'smoke_out'
EVENT_COUNT = 300
WARM_UP_COUNT = 30
LATENCY_BUDGET_SECONDS = 5
READ_TIMEOUT_SECONDS = 90
PLAN_MRR_USD = {
    'emprendedor': Decimal('10.00'),
    'pyme': Decimal('25.00'),
    'pro': Decimal('50.00'),
    'plus': Decimal('100.00')
}

SUBMIT_HINT = (
    'The platform submits it when it starts. Submit it again from the host '
    'with "docker compose -f .docker/docker-compose.yml up -d smoke-job"')
JOB_WAIT_SECONDS = 180


def smoke_job_is_running():
    try:
        with urlopen(f'{FLINK_REST_URL}/jobs/overview', timeout=10) as response:
            jobs = json.load(response)['jobs']
    except OSError:
        return False
    return any(job['name'] == 'smoke' and job['state'] == 'RUNNING'
               for job in jobs)


def wait_for_smoke_job():
    deadline = time.time() + JOB_WAIT_SECONDS
    while time.time() < deadline:
        if smoke_job_is_running():
            return True
        time.sleep(2)
    return False


def build_events(run_id, count=EVENT_COUNT):
    plans = list(PLAN_MRR_USD)
    events = []
    for index in range(count):
        is_churn = index % 10 == 0
        events.append({
            'event_id': f'{run_id}-{index}',
            'event_time': datetime.now(timezone.utc),
            'customer_id': f'C{index % 50:06d}',
            'country': 'CO',
            'segment': 'pyme',
            'event_type': 'churn' if is_churn else 'upgrade',
            'plan_id': None if is_churn else plans[index % len(plans)]
        })
    return events


def produce(registry, events):
    serializer = AvroSerializer(registry,
                                SCHEMA_PATH.read_text(encoding='utf-8'))
    producer = Producer({
        'bootstrap.servers': BOOTSTRAP_SERVERS
    })
    context = SerializationContext(INPUT_TOPIC, MessageField.VALUE)
    for event in events:
        producer.produce(INPUT_TOPIC,
                         key=event['customer_id'],
                         value=serializer(event, context))
    producer.flush(30)


def consume(registry, run_id, offsets, count=EVENT_COUNT):
    deserializer = AvroDeserializer(registry)
    consumer = Consumer({
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'group.id': f'smoke-test-{uuid.uuid4()}',
        'auto.offset.reset': 'earliest',
        'isolation.level': 'read_committed',
        'enable.auto.commit': False
    })
    consumer.assign([
        TopicPartition(OUTPUT_TOPIC, partition, offset)
        for partition, offset in offsets.items()
    ])
    received = []
    deadline = time.time() + READ_TIMEOUT_SECONDS
    while len(received) < count and time.time() < deadline:
        message = consumer.poll(1.0)
        if message is None or message.error():
            continue
        value = deserializer(
            message.value(),
            SerializationContext(OUTPUT_TOPIC, MessageField.VALUE))
        if value['event_id'].startswith(run_id):
            received.append((message.key().decode('utf-8'), value, time.time()))
    consumer.close()
    return received


@pytest.mark.usefixtures('kafka_admin')
def test_events_cross_the_platform_with_exact_decimals(registry):
    if not wait_for_smoke_job():
        pytest.fail(f'The smoke job is not running. {SUBMIT_HINT}')

    warm_up_id = uuid.uuid4().hex[:8]
    offsets = end_offsets(OUTPUT_TOPIC)
    produce(registry, build_events(warm_up_id, WARM_UP_COUNT))
    assert len(consume(registry, warm_up_id, offsets,
                       WARM_UP_COUNT)) == WARM_UP_COUNT

    run_id = uuid.uuid4().hex[:8]
    offsets = end_offsets(OUTPUT_TOPIC)
    events = build_events(run_id)
    produce(registry, events)
    received = consume(registry, run_id, offsets)

    assert sorted(value['event_id']
                  for _, value, _ in received) == sorted(event['event_id']
                                                         for event in events)
    for key, value, _ in received:
        assert key == value['customer_id']
        assert value['mrr_usd'] == PLAN_MRR_USD.get(value['plan_id'])

    latencies = [
        received_at - value['event_time'].timestamp()
        for _, value, received_at in received
    ]
    p50 = statistics.median(latencies)
    p95 = statistics.quantiles(latencies, n=20)[-1]
    print(f'\nlatency p50={p50:.2f}s p95={p95:.2f}s')
    assert p95 < LATENCY_BUDGET_SECONDS


def test_the_smoke_topic_keeps_one_hour_like_the_others(kafka_admin):
    resource = ConfigResource(ConfigResource.Type.TOPIC, OUTPUT_TOPIC)
    configs = kafka_admin.describe_configs([resource])[resource].result()
    assert configs['retention.ms'].value == '3600000'
