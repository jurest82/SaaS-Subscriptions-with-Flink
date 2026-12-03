import os
import signal
import threading
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

from generator.api import make_server
from generator.emitter import Emitter
from generator.engine import Engine
from generator.publisher import KafkaPublisher

SCHEMAS_PATH = Path(__file__).resolve().parents[1] / 'contracts' / 'avro'


def serializer(registry, file_name):
    schema = (SCHEMAS_PATH / file_name).read_text(encoding='utf-8')
    return AvroSerializer(registry, schema)


def main():
    port = int(os.environ.get('GENERATOR_PORT', '8090'))
    registry = SchemaRegistryClient({
        'url':
            os.environ.get('SCHEMA_REGISTRY_URL', 'http://schema-registry:8081')
    })
    producer = Producer({
        'bootstrap.servers':
            os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092'),
        'enable.idempotence':
            True,
        'linger.ms':
            20
    })
    publisher = KafkaPublisher(producer,
                               serializer(registry, 'membership_event.avsc'),
                               serializer(registry, 'customer_initial.avsc'))
    emitter = Emitter(Engine(), publisher)

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    server = make_server(emitter, port)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f'Generator paused, control API on port {port}', flush=True)

    emitter.run(stop)
    server.shutdown()
    publisher.flush()


if __name__ == '__main__':
    main()
