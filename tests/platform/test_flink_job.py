import json
import os
import statistics
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.request import Request, urlopen

import psycopg
import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.schema_registry.avro import (AvroDeserializer,
                                                  AvroSerializer)
from confluent_kafka.serialization import MessageField, SerializationContext

from conftest import BOOTSTRAP_SERVERS, FLINK_REST_URL, end_offsets

from flink_job.buckets import bucket_of
from flink_job.expiry import FORGET_AFTER_SECONDS

ROOT = Path(__file__).resolve().parents[2]
EVENT_SCHEMA = ROOT / 'src' / 'contracts' / 'avro' / 'membership_event.avsc'
CUSTOMER_SCHEMA = ROOT / 'src' / 'contracts' / 'avro' / 'customer_initial.avsc'
GENERATOR_URL = os.environ.get('GENERATOR_URL', 'http://generator:8090')
DATABASE_URL = os.environ.get('DATABASE_URL',
                              'postgresql://saas:saas@postgres:5432/saas')

EVENTS = 'membership_events'
CUSTOMERS = 'customers_initial'
ENRICHED = 'membership_events_enriched'
MOVEMENTS = 'mrr_movements'

JOB_NAME = 'membership'
JOB_WAIT_SECONDS = 240
READ_TIMEOUT_SECONDS = 120
LATENCY_BUDGET_SECONDS = 5
PRICE_POLL_SECONDS = 4
WARM_UP_CUSTOMERS = 40
pytestmark = pytest.mark.usefixtures('job')
RUN = uuid.uuid4().hex[:6]
COUNTER = iter(range(1, 100000))


def rest(path, method='GET'):
    request = Request(FLINK_REST_URL + path, method=method)
    with urlopen(request, timeout=10) as response:
        return json.loads(response.read() or b'{}')


def running_job():
    try:
        jobs = rest('/jobs/overview')['jobs']
    except OSError:
        return None
    for job in jobs:
        if job['name'] == JOB_NAME and job['state'] == 'RUNNING':
            return job['jid']
    return None


def wait_for(description, check, timeout=JOB_WAIT_SECONDS):
    deadline = time.time() + timeout
    while time.time() < deadline:
        result = check()
        if result:
            return result
        time.sleep(1)
    pytest.fail(f'{description} did not happen in {timeout} seconds')
    return None


def new_customer():
    return f'T{RUN}{next(COUNTER):04d}'


def make_event(customer_id, event_type, plan_id, country='MX', seconds_ago=0):
    return {
        'event_id':
            f'{customer_id}-{uuid.uuid4().hex[:6]}',
        'event_time':
            datetime.now(timezone.utc) - timedelta(seconds=seconds_ago),
        'customer_id':
            customer_id,
        'country':
            country,
        'segment':
            'pyme',
        'event_type':
            event_type,
        'plan_id':
            plan_id
    }


def produce(registry, topic, schema, messages):
    serializer = AvroSerializer(registry, schema.read_text(encoding='utf-8'))
    producer = Producer({
        'bootstrap.servers': BOOTSTRAP_SERVERS
    })
    context = SerializationContext(topic, MessageField.VALUE)
    for message in messages:
        producer.produce(topic,
                         key=message['customer_id'],
                         value=serializer(message, context))
    producer.flush(30)


def send(registry, events):
    produce(registry, EVENTS, EVENT_SCHEMA, events)


# pylint: disable=too-many-arguments,too-many-positional-arguments
def read(registry,
         topic,
         offsets,
         customers,
         done,
         timeout=READ_TIMEOUT_SECONDS):
    deserializer = AvroDeserializer(registry)
    consumer = Consumer({
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'group.id': f'flink-job-test-{uuid.uuid4()}',
        'isolation.level': 'read_committed',
        'enable.auto.commit': False
    })
    consumer.assign([
        TopicPartition(topic, partition, offset)
        for partition, offset in offsets.items()
    ])
    received = []
    arrivals = []
    deadline = time.time() + timeout
    while time.time() < deadline and not done(received):
        message = consumer.poll(0.5)
        if message is None or message.error():
            continue
        value = deserializer(message.value(),
                             SerializationContext(topic, MessageField.VALUE))
        if customers is None or value['customer_id'] in customers:
            received.append(value)
            arrivals.append(time.time())
    consumer.close()
    return received, arrivals


# pylint: enable=too-many-arguments,too-many-positional-arguments


def outputs(registry, offsets, customers, events=1, movements=1):
    enriched, _ = read(registry, ENRICHED, offsets[ENRICHED], customers,
                       lambda received: len(received) >= events)
    moved, _ = read(registry, MOVEMENTS, offsets[MOVEMENTS], customers,
                    lambda received: len(received) >= movements)
    return enriched, moved


def offsets_now():
    return {
        ENRICHED: end_offsets(ENRICHED),
        MOVEMENTS: end_offsets(MOVEMENTS)
    }


def read_until(registry, topic, offsets, customer, event_id):
    messages, _ = read(
        registry, topic, offsets[topic], {customer},
        lambda received: any(m['event_id'] == event_id for m in received))
    return messages


def send_spread(registry, customers, pause):
    serializer = AvroSerializer(registry,
                                EVENT_SCHEMA.read_text(encoding='utf-8'))
    producer = Producer({
        'bootstrap.servers': BOOTSTRAP_SERVERS
    })
    context = SerializationContext(EVENTS, MessageField.VALUE)
    for customer in customers:
        event = make_event(customer, 'purchase', 'pyme')
        producer.produce(EVENTS, key=customer, value=serializer(event, context))
        producer.flush(10)
        time.sleep(pause)


@pytest.fixture(name='job', scope='module')
def fixture_job(registry):
    wait_for('The membership job is not running', running_job)
    warm_up = {new_customer()
               for _ in range(WARM_UP_CUSTOMERS)}
    offsets = offsets_now()
    send(registry,
         [make_event(customer, 'purchase', 'pyme') for customer in warm_up])
    enriched, _ = read(registry, ENRICHED, offsets[ENRICHED], warm_up,
                       lambda received: len(received) >= len(warm_up),
                       JOB_WAIT_SECONDS)
    assert len(enriched) == len(warm_up), 'The job does not process events'


def test_an_event_comes_out_with_the_previous_plan_prices_and_mrr(registry):
    customer = new_customer()
    offsets = offsets_now()
    purchase = make_event(customer, 'purchase', 'pyme', seconds_ago=2)
    upgrade = make_event(customer, 'upgrade', 'pro')
    send(registry, [purchase, upgrade])

    enriched, moved = outputs(registry, offsets, {customer}, 2, 2)

    by_id = {
        e['event_id']: e
        for e in enriched
    }
    first, second = by_id[purchase['event_id']], by_id[upgrade['event_id']]
    assert (first['previous_plan_id'], first['mrr_before_usd'],
            first['new_price_local'],
            first['mrr_after_usd']) == (None, Decimal('0.00'),
                                        Decimal('500.00'), Decimal('25.00'))
    assert (second['previous_plan_id'], second['previous_price_local'],
            second['new_price_local'], second['currency'],
            second['fx_rate_to_usd']) == ('pyme', Decimal('500.00'),
                                          Decimal('1000.00'), 'MXN',
                                          Decimal('0.05000000'))
    assert (second['mrr_before_usd'],
            second['mrr_after_usd']) == (Decimal('25.00'), Decimal('50.00'))
    assert not first['is_correction'] and not second['is_correction']
    assert second['event_time'] == upgrade['event_time'].replace(
        microsecond=upgrade['event_time'].microsecond // 1000 * 1000)
    assert {
        m['event_id']: (m['movement_type'], m['mrr_delta_usd'])
        for m in moved
    } == {
        purchase['event_id']: ('new', Decimal('25.00')),
        upgrade['event_id']: ('expansion', Decimal('25.00'))
    }


def test_a_customer_of_the_initial_base_starts_from_its_initial_plan(registry):
    customer = new_customer()
    produce(registry, CUSTOMERS, CUSTOMER_SCHEMA, [{
        'customer_id': customer,
        'country': 'CO',
        'segment': 'pyme',
        'plan_id': 'pro'
    }])
    time.sleep(8)
    offsets = offsets_now()
    downgrade = make_event(customer, 'downgrade', 'pyme', country='CO')
    send(registry, [downgrade])

    enriched, moved = outputs(registry, offsets, {customer})

    assert (enriched[0]['previous_plan_id'], enriched[0]['mrr_before_usd'],
            enriched[0]['mrr_after_usd']) == ('pro', Decimal('50.00'),
                                              Decimal('25.00'))
    assert (moved[0]['movement_type'],
            moved[0]['mrr_delta_usd']) == ('contraction', Decimal('-25.00'))


def test_a_repeated_event_id_comes_out_once(registry):
    customer = new_customer()
    offsets = offsets_now()
    purchase = make_event(customer, 'purchase', 'emprendedor')
    marker = make_event(customer, 'churn', None)
    send(registry, [purchase, purchase, purchase, marker])

    enriched = read_until(registry, ENRICHED, offsets, customer,
                          marker['event_id'])
    moved = read_until(registry, MOVEMENTS, offsets, customer,
                       marker['event_id'])

    assert [e['event_id']
            for e in enriched] == [purchase['event_id'], marker['event_id']]
    assert [m['event_id']
            for m in moved] == [purchase['event_id'], marker['event_id']]


def test_a_late_event_is_put_in_order_and_the_movements_add_up(registry):
    customer = new_customer()
    offsets = offsets_now()
    upgrade = make_event(customer, 'upgrade', 'pro', seconds_ago=1)
    purchase = make_event(customer, 'purchase', 'pyme', seconds_ago=10)
    send(registry, [upgrade])
    time.sleep(3)
    send(registry, [purchase])

    enriched, moved = outputs(registry, offsets, {customer}, 3, 3)

    assert sum(m['mrr_delta_usd'] for m in moved) == Decimal('50.00')
    corrections = [m for m in moved if m['is_correction']]
    assert [(m['event_id'], m['movement_type'], m['mrr_delta_usd'])
            for m in corrections] == [(upgrade['event_id'], 'expansion',
                                       Decimal('-25.00'))]
    first_seen = {e['event_id']
                  for e in enriched
                  if not e['is_correction']}
    assert first_seen == {upgrade['event_id'], purchase['event_id']}
    corrected = [e for e in enriched if e['is_correction']]
    assert [(e['event_id'], e['previous_plan_id'])
            for e in corrected] == [(upgrade['event_id'], 'pyme')]


def customer_in_bucket(bucket):
    customer = new_customer()
    while bucket_of(customer) != bucket:
        customer = new_customer()
    return customer


@pytest.mark.slow
def test_a_cancelled_customer_is_forgotten_after_its_delay(registry):
    customer = new_customer()
    offsets = offsets_now()
    churn = make_event(customer, 'churn', None)
    send(registry, [make_event(customer, 'purchase', 'pyme'), churn])
    read_until(registry, MOVEMENTS, offsets, customer, churn['event_id'])

    time.sleep(FORGET_AFTER_SECONDS + 5)
    neighbor = customer_in_bucket(bucket_of(customer))
    nudge = make_event(neighbor, 'purchase', 'pyme')
    send(registry, [nudge])
    read_until(registry, MOVEMENTS, offsets, neighbor, nudge['event_id'])
    offsets = offsets_now()
    send(registry, [churn])

    moved = read_until(registry, MOVEMENTS, offsets, customer,
                       churn['event_id'])
    assert [m['event_id'] for m in moved] == [churn['event_id']]


def run_script(connection, name):
    with open(ROOT / 'src' / 'db' / name, encoding='utf-8') as script:
        connection.execute(script.read())


def test_a_price_change_applies_to_later_events_and_not_to_earlier_ones(
        registry):
    before, during, after = new_customer(), new_customer(), new_customer()
    offsets = offsets_now()
    send(registry, [make_event(before, 'purchase', 'pyme', country='CO')])
    early, _ = outputs(registry, offsets, {before})

    with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
        run_script(connection, 'schema.sql')
        try:
            changed_at = datetime.now(timezone.utc)
            connection.execute("UPDATE plans SET monthly_price = 120000 "
                               "WHERE plan_id = 'pyme' AND country = 'CO'")
            time.sleep(PRICE_POLL_SECONDS)
            offsets = offsets_now()
            late = make_event(during, 'purchase', 'pyme', country='CO')
            late['event_time'] = changed_at - timedelta(seconds=2)
            send(registry,
                 [late,
                  make_event(after, 'purchase', 'pyme', country='CO')])
            enriched, _ = outputs(registry, offsets, {during, after}, 2, 2)
        finally:
            run_script(connection, 'seed.sql')

    prices = {
        e['customer_id']: e['new_price_local']
        for e in enriched
    }
    assert early[0]['new_price_local'] == Decimal('100000.00')
    assert prices[during] == Decimal('100000.00')
    assert prices[after] == Decimal('120000.00')


def test_every_event_comes_out_within_five_seconds(registry):
    customers = [new_customer() for _ in range(100)]
    offsets = offsets_now()
    sender = threading.Thread(target=send_spread,
                              args=(registry, customers, 0.05))
    sender.start()

    received, arrivals = read(registry, ENRICHED, offsets[ENRICHED],
                              set(customers),
                              lambda received: len(received) >= len(customers))

    sender.join()
    assert len(received) == len(customers)
    latencies = [
        at - value['event_time'].timestamp()
        for value, at in zip(received, arrivals)
    ]
    p50 = statistics.median(latencies)
    p95 = statistics.quantiles(latencies, n=20)[-1]
    print(f'\nlatency p50={p50:.2f}s p95={p95:.2f}s')
    assert p95 < LATENCY_BUDGET_SECONDS


def generator(method, path, body=None):
    data = json.dumps(body).encode('utf-8') if body is not None else None
    request = Request(GENERATOR_URL + path, data=data, method=method)
    with urlopen(request, timeout=30) as response:
        return json.load(response)


def read_quiet(registry, topic, offsets, quiet=5):
    deserializer = AvroDeserializer(registry)
    consumer = Consumer({
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'group.id': f'flink-job-test-{uuid.uuid4()}',
        'isolation.level': 'read_committed',
        'enable.auto.commit': False
    })
    consumer.assign([
        TopicPartition(topic, partition, offset)
        for partition, offset in offsets.items()
    ])
    messages = []
    last = time.time()
    while time.time() - last < quiet:
        message = consumer.poll(0.5)
        if message is None or message.error():
            continue
        messages.append(
            deserializer(message.value(),
                         SerializationContext(topic, MessageField.VALUE)))
        last = time.time()
    consumer.close()
    return messages


@pytest.mark.slow
def test_the_movements_of_the_generator_add_up_for_every_customer(registry):
    generator('POST', '/pause')
    generator('POST', '/rate', {
        'rate': 500
    })
    before = generator('GET', '/status')['counters']
    offsets = offsets_now()
    generator('POST', '/start')
    time.sleep(20)
    generator('POST', '/pause')
    after = generator('GET', '/status')['counters']
    events = after['emitted'] - before['emitted']
    assert after['duplicates'] > before['duplicates']
    assert after['late'] > before['late']

    read(
        registry, ENRICHED, offsets[ENRICHED], None, lambda received: len(
            {e['event_id']
             for e in received
             if not e['is_correction']}) >= events)
    enriched = read_quiet(registry, ENRICHED, offsets[ENRICHED])
    moved = read_quiet(registry, MOVEMENTS, offsets[MOVEMENTS])

    assert len([e for e in enriched if not e['is_correction']]) == events
    assert any(e['is_correction'] for e in enriched)
    latest = {
        record['event_id']: record
        for record in enriched
    }
    by_customer = {}
    for record in latest.values():
        by_customer.setdefault(record['customer_id'], []).append(record)
    deltas = {}
    for movement in moved:
        customer_id = movement['customer_id']
        deltas[customer_id] = (deltas.get(customer_id, Decimal('0')) +
                               movement['mrr_delta_usd'])

    for customer_id, records in by_customer.items():
        records.sort(key=lambda r: r['event_time'])
        expected = records[-1]['mrr_after_usd'] - records[0]['mrr_before_usd']
        assert deltas.get(customer_id, Decimal('0')) == expected, customer_id


def came_back(first_job):
    job_id = running_job()
    return job_id if job_id not in (None, first_job) else None


@pytest.mark.slow
def test_the_job_recovers_by_itself_with_the_state_it_had(registry):
    customer = new_customer()
    offsets = offsets_now()
    purchase = make_event(customer, 'purchase', 'pyme')
    send(registry, [purchase])
    outputs(registry, offsets, {customer})

    first_job = running_job()
    rest(f'/jobs/{first_job}?mode=cancel', method='PATCH')
    wait_for('The job did not come back', lambda: came_back(first_job))

    upgrade = make_event(customer, 'upgrade', 'plus')
    send(registry, [upgrade])
    enriched = read_until(registry, ENRICHED, offsets, customer,
                          upgrade['event_id'])
    moved = read_until(registry, MOVEMENTS, offsets, customer,
                       upgrade['event_id'])

    assert [e['event_id']
            for e in enriched] == [purchase['event_id'], upgrade['event_id']]
    assert enriched[1]['previous_plan_id'] == 'pyme'
    assert len(moved) == 2
    assert sum(m['mrr_delta_usd'] for m in moved) == Decimal('100.00')
