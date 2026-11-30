import io
import json
from datetime import datetime, timezone
from pathlib import Path

import fastavro
import pytest
from fastavro.validation import ValidationError

AVRO_PATH = Path(__file__).resolve().parents[2] / 'src' / 'contracts' / 'avro'

EVENT_FIELDS = [
    'event_id', 'event_time', 'customer_id', 'country', 'segment', 'event_type',
    'plan_id'
]


def load_schema(file_name):
    with open(AVRO_PATH / file_name, encoding='utf-8') as schema_file:
        return fastavro.parse_schema(json.load(schema_file))


def round_trip(schema, record):
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, schema, record)
    buffer.seek(0)
    return fastavro.schemaless_reader(buffer, schema)


@pytest.fixture(name='event_schema')
def fixture_event_schema():
    return load_schema('membership_event.avsc')


def build_event(**overrides):
    event = {
        'event_id': 'e-0001',
        'event_time': datetime(2026, 1, 15, 10, 30, tzinfo=timezone.utc),
        'customer_id': 'C000001',
        'country': 'CO',
        'segment': 'pyme',
        'event_type': 'upgrade',
        'plan_id': 'pro'
    }
    event.update(overrides)
    return event


def test_membership_event_has_the_fields_of_the_requirements(event_schema):
    assert [field['name'] for field in event_schema['fields']] == EVENT_FIELDS


def test_membership_event_round_trips_with_a_plan(event_schema):
    event = build_event()
    assert round_trip(event_schema, event) == event


def test_membership_event_round_trips_without_a_plan(event_schema):
    event = build_event(event_type='churn', plan_id=None)
    assert round_trip(event_schema, event) == event


def test_membership_event_keeps_the_milliseconds(event_schema):
    event_time = datetime(2026, 1, 15, 10, 30, 0, 123000, tzinfo=timezone.utc)
    event = build_event(event_time=event_time)
    assert round_trip(event_schema, event)['event_time'] == event_time


@pytest.mark.parametrize(
    'overrides',
    [
        {
            'event_id': None
        },
        {
            'event_time': 'yesterday'
        },
        {
            'customer_id': 7
        },
    ],
)
def test_membership_event_rejects_invalid_values(event_schema, overrides):
    with pytest.raises(ValidationError):
        fastavro.validate(build_event(**overrides), event_schema)


def test_membership_event_rejects_a_missing_field(event_schema):
    event = build_event()
    del event['event_id']
    with pytest.raises(ValidationError):
        fastavro.validate(event, event_schema)


def test_customer_initial_round_trips():
    schema = load_schema('customer_initial.avsc')
    customer = {
        'customer_id': 'C000001',
        'country': 'MX',
        'segment': 'contador',
        'plan_id': 'plus'
    }
    assert round_trip(schema, customer) == customer


def test_customer_initial_requires_a_plan():
    schema = load_schema('customer_initial.avsc')
    customer = {
        'customer_id': 'C000001',
        'country': 'MX',
        'segment': 'contador',
        'plan_id': None
    }
    with pytest.raises(ValidationError):
        fastavro.validate(customer, schema)
