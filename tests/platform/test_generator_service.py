import json
import os
import time
import uuid
from collections import Counter
from urllib.request import Request, urlopen

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from conftest import BOOTSTRAP_SERVERS, wait_until

from common.kafka_topics import create_topics, load_config

GENERATOR_URL = os.environ.get('GENERATOR_URL', 'http://generator:8090')
EVENTS_TOPIC = 'membership_events'
CUSTOMERS_TOPIC = 'customers_initial'


def api(method, path, body=None, timeout=30):
    data = json.dumps(body).encode('utf-8') if body is not None else None
    request = Request(GENERATOR_URL + path, data=data, method=method)
    with urlopen(request, timeout=timeout) as response:
        return json.load(response)


def end_offsets(topic):
    consumer = Consumer({
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'group.id': f'offsets-{uuid.uuid4()}'
    })
    try:
        partitions = consumer.list_topics(topic,
                                          timeout=10).topics[topic].partitions
        return {
            partition:
                consumer.get_watermark_offsets(TopicPartition(topic, partition),
                                               timeout=10,
                                               cached=False)[1]
            for partition in partitions
        }
    finally:
        consumer.close()


def read(topic, start_offsets, count, registry):
    deserializer = AvroDeserializer(registry)
    consumer = Consumer({
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'group.id': f'read-{uuid.uuid4()}',
        'enable.auto.commit': False
    })
    consumer.assign([
        TopicPartition(topic, partition, offset)
        for partition, offset in start_offsets.items()
    ])
    messages = []
    deadline = time.time() + 120
    while len(messages) < count and time.time() < deadline:
        message = consumer.poll(1.0)
        if message is None or message.error():
            continue
        value = deserializer(message.value(),
                             SerializationContext(topic, MessageField.VALUE))
        messages.append((message.key().decode('utf-8'), value))
    consumer.close()
    return messages


def wait_for_delivery(before, expected):

    def delivered():
        after = end_offsets(EVENTS_TOPIC)
        assert sum(after.values()) - sum(before.values()) == expected

    wait_until(delivered, 'The messages of the generator')


def recreate_topic(admin, topic):
    for future in admin.delete_topics([topic]).values():
        future.result()

    def deleted():
        assert topic not in admin.list_topics(timeout=5).topics

    wait_until(deleted, f'The deletion of {topic}')
    wait_until(lambda: create_topics(admin, load_config()),
               f'The topic {topic}')


@pytest.fixture(name='generator', autouse=True)
def fixture_generator(kafka_admin, registry):
    kafka_admin.list_topics(timeout=10)
    registry.get_subjects()
    wait_until(lambda: api('GET', '/status'),
               f'The generator at {GENERATOR_URL}')
    api('POST', '/pause')
    api('POST', '/rate', {
        'rate': 1000
    })
    yield
    api('POST', '/pause')
    api('POST', '/rate', {
        'rate': 1000
    })


def test_the_generator_emits_valid_events_and_stops_when_paused(registry):
    api('POST', '/rate', {
        'rate': 200
    })
    counters_before = api('GET', '/status')['counters']
    before = end_offsets(EVENTS_TOPIC)

    api('POST', '/start')
    time.sleep(5)
    api('POST', '/pause')

    counters = api('GET', '/status')['counters']
    emitted = counters['emitted'] - counters_before['emitted']
    duplicates = counters['duplicates'] - counters_before['duplicates']
    assert 900 <= emitted <= 1100
    wait_for_delivery(before, emitted + duplicates)

    messages = read(EVENTS_TOPIC, before, emitted + duplicates, registry)
    ids = Counter(value['event_id'] for _, value in messages)
    assert len(messages) == emitted + duplicates
    assert len(ids) == emitted
    assert sum(count - 1 for count in ids.values()) == duplicates
    for key, value in messages:
        assert key == value['customer_id']
        assert value['country'] in {'MX', 'CO', 'DO'}
        assert value['segment'] in {'pyme', 'contador'}
        assert (value['plan_id'] is None) == (value['event_type'] == 'churn')

    time.sleep(3)
    wait_for_delivery(before, emitted + duplicates)


def test_the_generator_sustains_3000_events_per_second():
    api('POST', '/rate', {
        'rate': 3000
    })
    counters_before = api('GET', '/status')['counters']
    before = end_offsets(EVENTS_TOPIC)

    started = time.monotonic()
    api('POST', '/start')
    time.sleep(10)
    api('POST', '/pause')
    elapsed = time.monotonic() - started

    counters = api('GET', '/status')['counters']
    emitted = counters['emitted'] - counters_before['emitted']
    duplicates = counters['duplicates'] - counters_before['duplicates']
    assert emitted >= 0.95 * 3000 * elapsed
    wait_for_delivery(before, emitted + duplicates)


def test_reset_publishes_the_100000_initial_customers(kafka_admin, registry):
    recreate_topic(kafka_admin, CUSTOMERS_TOPIC)

    assert api('POST', '/reset', timeout=180)['state'] == 'paused'

    offsets = end_offsets(CUSTOMERS_TOPIC)
    assert sum(offsets.values()) == 100000
    messages = read(CUSTOMERS_TOPIC, {
        partition: 0
        for partition in offsets
    }, 100000, registry)
    assert Counter(value['country'] for _, value in messages) == {
        'MX': 45000,
        'CO': 35000,
        'DO': 20000
    }
    assert len({key
                for key, _ in messages}) == 100000
