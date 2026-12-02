import logging
import threading
import time

from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

TOPIC = 'mrr_movements'
BATCH_ROWS = 2000
BATCH_SECONDS = 0.2
POLL_SECONDS = 0.1
PARTITIONS = 3
RETRY_SECONDS = 2
LOGGER = logging.getLogger('verifier')


def to_row(message, value):
    """One tuple per message, in the order of the columns of the table."""
    return (message.partition(), message.offset(), value['event_id'],
            value['customer_id'], value['country'], value['segment'],
            value['event_time'], value['mrr_delta_usd'], value['movement_type'],
            value['is_correction'])


class Collector(threading.Thread):
    """Reads `mrr_movements` with `read_committed` and stores every message.
    It starts where the store stopped, or at the beginning of the topic."""

    def __init__(self, store, make_consumer, decode, partitions=PARTITIONS):
        super().__init__(daemon=True)
        self.store = store
        self.make_consumer = make_consumer
        self.decode = decode
        self.partitions = partitions
        self.stopping = threading.Event()
        self.reopen = threading.Event()
        self.idle = threading.Event()
        self.clear_next = False

    def restart(self, clear=False):
        """Closes the consumer and opens a new one at the saved offsets, or
        at the beginning after clearing the store. The clearing happens in the
        thread of the collector, between the two consumers, so no batch of the
        old one lands after it."""
        self.idle.clear()
        self.clear_next = clear
        self.reopen.set()
        self.idle.wait(30)

    def stop(self):
        self.stopping.set()

    def assignment(self):
        saved = self.store.next_offsets()
        return [
            TopicPartition(TOPIC, partition,
                           saved.get(partition, OFFSET_BEGINNING))
            for partition in range(self.partitions)
        ]

    def run(self):
        while not self.stopping.is_set():
            if self.clear_next:
                self.store.clear()
                self.clear_next = False
            self.reopen.clear()
            consumer = self.make_consumer()
            consumer.assign(self.assignment())
            self.idle.set()
            try:
                while not (self.stopping.is_set() or self.reopen.is_set()):
                    self.step(consumer)
            except Exception:  # pylint: disable=broad-exception-caught
                LOGGER.exception('The collector failed, reading again from '
                                 'the saved offsets')
                self.stopping.wait(RETRY_SECONDS)
            finally:
                consumer.close()

    def step(self, consumer):
        rows = []
        reached = {}
        deadline = time.monotonic() + BATCH_SECONDS
        while len(rows) < BATCH_ROWS and time.monotonic() < deadline:
            message = consumer.poll(POLL_SECONDS)
            if message is None:
                continue
            if message.error():
                continue
            rows.append(to_row(message, self.decode(message.value())))
            reached[message.partition()] = message.offset() + 1
        if rows:
            self.store.insert_batch(rows, reached)


def real_consumer(bootstrap_servers):
    return Consumer({
        'bootstrap.servers': bootstrap_servers,
        'group.id': 'verifier',
        'enable.auto.commit': False,
        'isolation.level': 'read_committed'
    })


def real_decoder(registry_url):
    deserializer = AvroDeserializer(SchemaRegistryClient({
        'url': registry_url
    }))
    context = SerializationContext(TOPIC, MessageField.VALUE)
    return lambda payload: deserializer(payload, context)
