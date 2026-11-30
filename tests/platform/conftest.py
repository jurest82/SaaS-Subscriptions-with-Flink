import os
import time

import pytest
from confluent_kafka.admin import AdminClient
from confluent_kafka.schema_registry import SchemaRegistryClient

BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
SCHEMA_REGISTRY_URL = os.environ.get('SCHEMA_REGISTRY_URL',
                                     'http://schema-registry:8081')
FLINK_REST_URL = os.environ.get('FLINK_REST_URL',
                                'http://flink-jobmanager:8081')

START_HINT = (
    'The platform starts with the development container, or with "docker '
    'compose -f infrastructure/compose/docker-compose.yml up -d --build"')

STARTUP_WAIT_SECONDS = 180


def wait_until(check, description):
    deadline = time.time() + STARTUP_WAIT_SECONDS
    last_error = None
    while time.time() < deadline:
        try:
            check()
            return
        except Exception as error:  # pylint: disable=broad-exception-caught
            last_error = error
            time.sleep(3)
    pytest.fail(f'{description} is not available. {START_HINT}. {last_error}')


@pytest.fixture(name='kafka_admin', scope='session')
def fixture_kafka_admin():
    admin = AdminClient({
        'bootstrap.servers': BOOTSTRAP_SERVERS
    })
    wait_until(lambda: admin.list_topics(timeout=5),
               f'Kafka at {BOOTSTRAP_SERVERS}')
    return admin


@pytest.fixture(name='registry', scope='session')
def fixture_registry():
    client = SchemaRegistryClient({
        'url': SCHEMA_REGISTRY_URL
    })
    wait_until(client.get_subjects, f'Schema Registry at {SCHEMA_REGISTRY_URL}')
    return client
