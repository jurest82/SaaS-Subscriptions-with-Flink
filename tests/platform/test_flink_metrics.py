import statistics
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from conftest import BOOTSTRAP_SERVERS
from test_flink_job import (CUSTOMER_SCHEMA, CUSTOMERS, JOB_WAIT_SECONDS,
                            MOVEMENTS, came_back, generator, make_event,
                            new_customer, offsets_now, produce, read_quiet,
                            rest, running_job, send, wait_for)

from flink_job.buckets import BUCKETS, bucket_of

METRICS = 'metrics'
WAIT_SECONDS = 60
LATENCY_BUDGET_SECONDS = 5
DERIVED = {'arpa', 'nrr', 'quick_ratio', 'newest_event_time'}
ZERO = Decimal('0')
RECEIVED = ('events_received', 'total', None)
RUN_ID = uuid.uuid4().hex[:4]


class Snapshots:
    """Reads the snapshots of the metrics topic: the rows of a tick share
    their emitted_at and end with a snapshot_end row."""

    def __init__(self, registry):
        self.deserializer = AvroDeserializer(registry)
        self.consumer = Consumer({
            'bootstrap.servers': BOOTSTRAP_SERVERS,
            'group.id': f'metrics-test-{uuid.uuid4()}',
            'isolation.level': 'read_committed',
            'enable.auto.commit': False
        })
        partition = TopicPartition(METRICS, 0)
        low, high = self.consumer.get_watermark_offsets(partition, timeout=10)
        self.consumer.assign([TopicPartition(METRICS, 0, max(low, high - 300))])
        self.rows = {}
        self.latest = None

    def close(self):
        self.consumer.close()

    def poll(self):
        message = self.consumer.poll(0.5)
        if message is None or message.error():
            return None
        row = self.deserializer(
            message.value(), SerializationContext(METRICS, MessageField.VALUE))
        tick = self.rows.setdefault(row['emitted_at'], {})
        if row['metric'] == 'snapshot_end':
            self.latest = (row['emitted_at'], self.rows.pop(row['emitted_at']))
            return self.latest
        tick[(row['metric'], row['dimension'],
              row['window_start'])] = row['value']
        return None

    def wait(self, check, timeout=WAIT_SECONDS):
        deadline = time.time() + timeout
        while time.time() < deadline:
            snapshot = self.poll()
            if snapshot and check(*snapshot):
                return snapshot[1]
        pytest.fail('The metrics did not reach the expected state in time')
        return None

    def fresh(self):
        now = datetime.now(timezone.utc)
        return self.wait(lambda at, _: at > now)

    def after_received(self, before, count):
        target = before[RECEIVED] + count
        return self.wait(lambda _, rows: rows[RECEIVED] >= target)


def changes(before, after):
    return {
        (m, d): after[(m, d, w)] - before.get((m, d, w), ZERO)
        for m, d, w in after
        if w is None and m not in DERIVED and after[(
            m, d, w)] != before.get((m, d, w), ZERO)
    }


@pytest.fixture(name='snapshots')
def fixture_snapshots(registry):
    wait_for('The membership job is not running', running_job)
    snapshots = Snapshots(registry)
    snapshots.wait(lambda *_: True, JOB_WAIT_SECONDS)
    yield snapshots
    snapshots.close()


def test_a_customer_moves_the_state_metrics_step_by_step(registry, snapshots):
    customer = new_customer()
    before = snapshots.fresh()

    send(registry, [make_event(customer, 'purchase', 'pyme', seconds_ago=3)])
    purchased = snapshots.after_received(before, 1)
    assert changes(before, purchased) == {
        ('mrr_total', 'total'): 25,
        ('mrr_country', 'MX'): 25,
        ('mrr_plan', 'pyme'): 25,
        ('active_customers', 'total'): 1,
        ('active_customers', 'MX'): 1,
        ('events_received', 'total'): 1,
        ('enriched_emitted', 'total'): 1,
        ('movements_emitted', 'total'): 1
    }

    send(registry, [make_event(customer, 'upgrade', 'pro', seconds_ago=2)])
    upgraded = snapshots.after_received(purchased, 1)
    assert changes(purchased, upgraded) == {
        ('mrr_total', 'total'): 25,
        ('mrr_country', 'MX'): 25,
        ('mrr_plan', 'pyme'): -25,
        ('mrr_plan', 'pro'): 50,
        ('events_received', 'total'): 1,
        ('enriched_emitted', 'total'): 1,
        ('movements_emitted', 'total'): 1
    }

    send(registry, [make_event(customer, 'churn', None, seconds_ago=1)])
    cancelled = snapshots.after_received(upgraded, 1)
    assert changes(upgraded, cancelled) == {
        ('mrr_total', 'total'): -50,
        ('mrr_country', 'MX'): -50,
        ('mrr_plan', 'pro'): -50,
        ('active_customers', 'total'): -1,
        ('active_customers', 'MX'): -1,
        ('events_received', 'total'): 1,
        ('enriched_emitted', 'total'): 1,
        ('movements_emitted', 'total'): 1
    }


def test_every_bucket_of_customers_reaches_the_metrics(registry, snapshots):
    chosen, number = {}, 0
    while len(chosen) < BUCKETS:
        customer = f'B{RUN_ID}{number:05d}'
        chosen.setdefault(bucket_of(customer), customer)
        number += 1
    before = snapshots.fresh()

    send(registry, [
        make_event(customer, 'purchase', 'pyme')
        for customer in chosen.values()
    ])
    after = snapshots.after_received(before, BUCKETS)

    assert changes(before, after) == {
        ('mrr_total', 'total'): 25 * BUCKETS,
        ('mrr_country', 'MX'): 25 * BUCKETS,
        ('mrr_plan', 'pyme'): 25 * BUCKETS,
        ('active_customers', 'total'): BUCKETS,
        ('active_customers', 'MX'): BUCKETS,
        ('events_received', 'total'): BUCKETS,
        ('enriched_emitted', 'total'): BUCKETS,
        ('movements_emitted', 'total'): BUCKETS
    }


def test_a_repeated_event_is_counted_as_discarded_and_adds_no_mrr(
        registry, snapshots):
    before = snapshots.fresh()
    purchase = make_event(new_customer(), 'purchase', 'pyme')

    send(registry, [purchase, purchase])
    after = snapshots.after_received(before, 2)

    assert changes(before, after) == {
        ('mrr_total', 'total'): 25,
        ('mrr_country', 'MX'): 25,
        ('mrr_plan', 'pyme'): 25,
        ('active_customers', 'total'): 1,
        ('active_customers', 'MX'): 1,
        ('events_received', 'total'): 2,
        ('duplicates_discarded', 'total'): 1,
        ('enriched_emitted', 'total'): 1,
        ('movements_emitted', 'total'): 1
    }


def test_an_initial_customer_that_cancels_moves_the_churn_and_the_nrr(
        registry, snapshots):
    customer = new_customer()
    before = snapshots.fresh()

    produce(registry, CUSTOMERS, CUSTOMER_SCHEMA, [{
        'customer_id': customer,
        'country': 'MX',
        'segment': 'pyme',
        'plan_id': 'pyme'
    }])
    loaded = snapshots.wait(lambda _, rows: rows[
        ('initial_customers', 'total', None)] > before[
            ('initial_customers', 'total', None)])
    assert changes(before, loaded) == {
        ('initial_customers', 'total'): 1,
        ('initial_mrr', 'total'): 25,
        ('mrr_total', 'total'): 25,
        ('mrr_country', 'MX'): 25,
        ('mrr_plan', 'pyme'): 25,
        ('active_customers', 'total'): 1,
        ('active_customers', 'MX'): 1
    }

    send(registry, [make_event(customer, 'churn', None)])
    after = snapshots.after_received(loaded, 1)

    initial_mrr = loaded[('initial_mrr', 'total', None)]
    expected_nrr = loaded[('nrr', 'total', None)] * initial_mrr - 25
    assert abs(after[('nrr', 'total', None)] -
               expected_nrr / initial_mrr) < 1e-5
    assert changes(loaded,
                   after)[('customer_churn', 'total')] == Decimal('0.00001')
    assert changes(loaded, after)[('mrr_total', 'total')] == -25


def test_the_movements_go_to_the_window_of_their_event_time(
        registry, snapshots):
    before = snapshots.fresh()
    start = datetime.fromtimestamp((time.time() - 12) // 10 * 10, timezone.utc)
    previous = start - timedelta(seconds=10)
    key = ('movement', 'new', start)
    previous_key = ('movement', 'new', previous)

    events = [make_event(new_customer(), 'purchase', 'pyme') for _ in range(2)]
    events[0]['event_time'] = start + timedelta(seconds=1)
    events[1]['event_time'] = start + timedelta(seconds=3)
    send(registry, events)
    two = snapshots.after_received(before, 2)
    assert two[key] - before.get(key, ZERO) == 50

    late = make_event(new_customer(), 'purchase', 'pyme')
    late['event_time'] = previous + timedelta(seconds=4)
    send(registry, [late])
    three = snapshots.after_received(two, 1)

    assert three[previous_key] - two.get(previous_key, ZERO) == 25
    assert three[key] == two[key]


@pytest.mark.slow
def test_every_change_shows_in_the_metrics_within_five_seconds(
        registry, snapshots):
    latencies = []
    last = snapshots.fresh()
    for _ in range(20):
        sent = time.time()
        send(registry, [make_event(new_customer(), 'purchase', 'pyme')])
        last = snapshots.after_received(last, 1)
        latencies.append(time.time() - sent)
        time.sleep(0.3)

    p50 = statistics.median(latencies)
    p90 = statistics.quantiles(latencies, n=10)[-1]
    print(f'\nmetrics latency p50={p50:.2f}s p90={p90:.2f}s')
    assert p90 < LATENCY_BUDGET_SECONDS


@pytest.mark.slow
def test_the_mrr_of_the_metrics_equals_the_sum_of_the_movements(
        registry, snapshots):
    generator('POST', '/pause')
    generator('POST', '/rate', {
        'rate': 500
    })
    before = snapshots.fresh()
    counters = generator('GET', '/status')['counters']
    offsets = offsets_now()

    generator('POST', '/start')
    time.sleep(20)
    generator('POST', '/pause')
    counters_after = generator('GET', '/status')['counters']
    arrived = ((counters_after['emitted'] - counters['emitted']) +
               (counters_after['duplicates'] - counters['duplicates']))

    snapshots.wait(lambda _, rows: rows[RECEIVED] - before[RECEIVED] >= arrived)
    time.sleep(3)
    last = snapshots.fresh()
    moved = read_quiet(registry, MOVEMENTS, offsets[MOVEMENTS])

    assert last[RECEIVED] - before[RECEIVED] == arrived
    total = sum(m['mrr_delta_usd'] for m in moved)
    assert total != 0
    assert last[('mrr_total', 'total', None)] - before[('mrr_total', 'total',
                                                        None)] == total


@pytest.mark.slow
def test_the_counters_continue_after_the_job_recovers(registry, snapshots):
    before = snapshots.fresh()
    send(registry, [make_event(new_customer(), 'purchase', 'pyme')])
    first = snapshots.after_received(before, 1)

    first_job = running_job()
    rest(f'/jobs/{first_job}?mode=cancel', method='PATCH')
    wait_for('The job did not come back', lambda: came_back(first_job))
    resumed = snapshots.wait(lambda *_: True, JOB_WAIT_SECONDS)
    assert resumed[RECEIVED] >= first[RECEIVED]

    send(registry, [make_event(new_customer(), 'purchase', 'pyme')])
    last = snapshots.after_received(first, 1)

    assert last[RECEIVED] == first[RECEIVED] + 1
    assert last[('mrr_total', 'total',
                 None)] == first[('mrr_total', 'total', None)] + 25
