import json
import random
from pathlib import Path

import fastavro
import pytest

from load_producer import build_event

SCHEMA_PATH = (Path(__file__).resolve().parents[2] / 'src' / 'contracts' /
               'avro' / 'membership_event.avsc')


@pytest.fixture(name='schema', scope='module')
def fixture_schema():
    with open(SCHEMA_PATH, encoding='utf-8') as schema_file:
        return fastavro.parse_schema(json.load(schema_file))


def test_the_generated_events_match_the_contract(schema):
    rng = random.Random(7)
    for _ in range(500):
        assert fastavro.validate(build_event(rng), schema)


def test_only_a_churn_has_no_plan():
    rng = random.Random(7)
    events = [build_event(rng) for _ in range(500)]
    assert {event['event_type']
            for event in events
            } == {'purchase', 'upgrade', 'downgrade', 'churn'}
    for event in events:
        assert (event['plan_id'] is None) == (event['event_type'] == 'churn')
