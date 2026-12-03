import threading
from datetime import datetime
from decimal import Decimal

from confluent_kafka import OFFSET_BEGINNING

from verifier.collector import Collector, to_row

EVENT_TIME = datetime(2026, 1, 15, 10, 0, 0)


class FakeMessage:

    def __init__(self, partition, offset, delta, error=False):
        self.partition_number = partition
        self.offset_number = offset
        self.delta = Decimal(delta)
        self.failed = error

    def partition(self):
        return self.partition_number

    def offset(self):
        return self.offset_number

    def error(self):
        return self.failed

    def value(self):
        return self


class FakeConsumer:

    def __init__(self, messages):
        self.messages = list(messages)
        self.assigned = None
        self.closed = False

    def assign(self, partitions):
        self.assigned = partitions

    def poll(self, _timeout):
        return self.messages.pop(0) if self.messages else None

    def close(self):
        self.closed = True


class FakeStore:

    def __init__(self, saved=None):
        self.saved = saved or {}
        self.batches = []
        self.cleared = 0

    def next_offsets(self):
        return self.saved

    def insert_batch(self, rows, reached):
        self.batches.append((rows, reached))
        return len(rows)

    def clear(self):
        self.cleared += 1
        self.saved = {}


def decode(message):
    return {
        'event_id': f'E{message.partition()}-{message.offset()}',
        'customer_id': 'C000001',
        'country': 'MX',
        'segment': 'pyme',
        'event_time': EVENT_TIME,
        'mrr_delta_usd': message.delta,
        'movement_type': 'expansion',
        'is_correction': False
    }


def collector(store, consumer):
    return Collector(store, lambda: consumer, decode)


def test_a_message_becomes_a_row_with_its_partition_and_offset():
    message = FakeMessage(2, 41, '7.50')

    assert to_row(message,
                  decode(message)) == (2, 41, 'E2-41',
                                       'C000001', 'MX', 'pyme', EVENT_TIME,
                                       Decimal('7.50'), 'expansion', False)


def test_a_step_stores_the_messages_and_the_offsets_it_reached():
    consumer = FakeConsumer([
        FakeMessage(0, 0, '1.00'),
        FakeMessage(1, 5, '2.00'),
        FakeMessage(0, 1, '3.00')
    ])
    store = FakeStore()

    collector(store, consumer).step(consumer)

    rows, reached = store.batches[0]
    assert [r[7] for r in rows
            ] == [Decimal('1.00'),
                  Decimal('2.00'),
                  Decimal('3.00')]
    assert reached == {
        0: 2,
        1: 6
    }


def test_a_message_with_an_error_is_skipped():
    consumer = FakeConsumer(
        [FakeMessage(0, 0, '1.00', error=True),
         FakeMessage(0, 1, '2.00')])
    store = FakeStore()

    collector(store, consumer).step(consumer)

    assert [r[1] for r in store.batches[0][0]] == [1]


def test_nothing_is_stored_when_there_are_no_messages():
    consumer = FakeConsumer([])
    store = FakeStore()

    collector(store, consumer).step(consumer)

    assert not store.batches


def test_it_starts_where_the_store_stopped_and_at_the_beginning_otherwise():
    store = FakeStore(saved={
        0: 120,
        2: 7
    })

    assignment = collector(store, FakeConsumer([])).assignment()

    assert [(p.partition, p.offset)
            for p in assignment] == [(0, 120), (1, OFFSET_BEGINNING), (2, 7)]


def test_a_restart_with_clear_empties_the_store_before_the_new_reading():
    store = FakeStore(saved={
        0: 120
    })
    consumers = [FakeConsumer([]), FakeConsumer([])]
    made = []

    def make():
        consumer = consumers[len(made)]
        made.append(consumer)
        return consumer

    worker = Collector(store, make, decode)
    worker.start()
    assert worker.idle.wait(5)
    assert [(p.partition, p.offset) for p in made[0].assigned][0] == (0, 120)

    worker.restart(clear=True)
    worker.stop()
    worker.join(5)

    assert store.cleared == 1
    assert made[0].closed
    assert [(p.partition, p.offset)
            for p in made[1].assigned][0] == (0, OFFSET_BEGINNING)
    assert not worker.is_alive()
    assert threading.active_count() >= 1
