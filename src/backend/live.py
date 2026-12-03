import threading
import time

from confluent_kafka import OFFSET_END, Consumer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from backend.snapshots import (Assembler, History, lag_seconds, metrics_view,
                               pipeline_view)

METRICS_TOPIC = 'metrics'
POLL_SECONDS = 1.0
INITIAL_CUSTOMERS = 100000


class Live:
    """What the dashboard shows: the latest snapshot of the metrics, the state
    of the job and the generator, and a short history for the charts."""

    def __init__(self, reset_status):
        self.lock = threading.Lock()
        self.reset_status = reset_status
        self.latest = None
        self.previous = None
        self.received_at = None
        self.flink = {
            'state': None,
            'lag_events': None
        }
        self.generator = None
        self.history = History()
        self.last_history_at = 0.0
        self.generation = 0

    def clear(self):
        with self.lock:
            self.generation += 1
            self.latest = None
            self.previous = None
            self.received_at = None
            self.history.clear()
            self.last_history_at = 0.0

    def on_snapshot(self, snapshot, generation):
        now = time.time()
        with self.lock:
            if generation != self.generation:
                return
            if self.latest is not None and now - self.received_at >= 1.0:
                self.previous = self.latest
            elif self.latest is None:
                self.previous = None
            self.latest = snapshot
            self.received_at = now
            if now - self.last_history_at >= 1.0 and self._loaded(snapshot):
                self.last_history_at = now
                self.history.append(self._point(now))

    def update(self, **changes):
        with self.lock:
            for key, value in changes.items():
                setattr(self, key, value)

    @staticmethod
    def _loaded(snapshot):
        return snapshot['rows'].get(('initial_customers', 'total', None),
                                    0) >= INITIAL_CUSTOMERS

    def ready(self):
        with self.lock:
            snapshot = self.latest
            state = self.flink['state']
        if snapshot is None or state != 'RUNNING':
            return False
        return self._loaded(snapshot)

    def state(self):
        now = time.time()
        with self.lock:
            return self._state(now)

    def _view(self):
        if self.latest is None:
            return None, None
        return (metrics_view(self.latest),
                pipeline_view(self.previous, self.latest, self.received_at))

    def _state(self, now):
        metrics, pipeline = self._view()
        rate = pipeline['events_per_second']['membership_events'] \
            if pipeline else 0.0
        lag = self.flink.get('lag_events')
        return {
            'timestamp':
                now,
            'age_seconds':
                None if self.received_at is None else round(
                    now - self.received_at, 2),
            'generator':
                self.generator,
            'flink': {
                'state': self.flink.get('state'),
                'lag_events': lag,
                'lag_seconds': lag_seconds(lag, rate)
            },
            'pipeline':
                pipeline,
            'metrics':
                metrics,
            'reset':
                self.reset_status()
        }

    def _point(self, now):
        metrics, pipeline = self._view()
        return {
            'timestamp': now,
            'mrr_total': metrics['mrr_total'],
            'mrr_country': metrics['mrr_country'],
            'mrr_plan': metrics['mrr_plan'],
            'active_customers': metrics['active_customers']['total'],
            'arpa': metrics['arpa'],
            'nrr': metrics['nrr'],
            'customer_churn': metrics['customer_churn'],
            'quick_ratio': metrics['quick_ratio'],
            'events_per_second': pipeline['events_per_second'],
            'latency_seconds': pipeline['latency_seconds']
        }


class MetricsReader(threading.Thread):
    """Reads the topic `metrics` from its end and hands over each snapshot."""

    def __init__(self, bootstrap_servers, registry_url, live):
        super().__init__(daemon=True)
        self.bootstrap_servers = bootstrap_servers
        self.deserializer = AvroDeserializer(
            SchemaRegistryClient({
                'url': registry_url
            }))
        self.live = live
        self.stopping = threading.Event()
        self.reopen = threading.Event()

    def restart(self):
        self.reopen.set()

    def stop(self):
        self.stopping.set()

    def run(self):
        while not self.stopping.is_set():
            self.reopen.clear()
            consumer = Consumer({
                'bootstrap.servers': self.bootstrap_servers,
                'group.id': 'backend-metrics-reader',
                'enable.auto.commit': False
            })
            consumer.assign([TopicPartition(METRICS_TOPIC, 0, OFFSET_END)])
            assembler = Assembler()
            try:
                while not (self.stopping.is_set() or self.reopen.is_set()):
                    self._read(consumer, assembler)
            finally:
                consumer.close()

    def _read(self, consumer, assembler):
        generation = self.live.generation
        message = consumer.poll(0.5)
        if message is None or message.error():
            return
        row = self.deserializer(
            message.value(),
            SerializationContext(METRICS_TOPIC, MessageField.VALUE))
        snapshot = assembler.feed(row)
        if snapshot is not None:
            self.live.on_snapshot(snapshot, generation)


class Poller(threading.Thread):
    """Once a second: the state of the job, the lag of Flink and the state of
    the generator. A failed probe keeps its last value out of the way."""

    def __init__(self, live, flink, kafka, generator):
        super().__init__(daemon=True)
        self.live = live
        self.flink = flink
        self.kafka = kafka
        self.generator = generator
        self.stopping = threading.Event()

    def stop(self):
        self.stopping.set()

    def run(self):
        while not self.stopping.wait(POLL_SECONDS):
            state = self._probe(self.flink.state, 'UNREACHABLE')
            lag = self._probe(self.kafka.lag, None)
            generator = self._probe(self.generator.status, None)
            self.live.update(flink={
                'state': state,
                'lag_events': lag
            },
                             generator=generator)

    @staticmethod
    def _probe(function, default):
        try:
            return function()
        except Exception:  # pylint: disable=broad-exception-caught
            return default
