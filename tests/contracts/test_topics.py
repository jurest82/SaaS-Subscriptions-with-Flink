import json
from pathlib import Path

import fastavro
import pytest
import yaml

CONTRACTS_PATH = Path(__file__).resolve().parents[2] / 'src' / 'contracts'


def load_topics():
    with open(CONTRACTS_PATH / 'topics.yml', encoding='utf-8') as topics_file:
        return yaml.safe_load(topics_file)['topics']


def read_schema(topic):
    with open(CONTRACTS_PATH / topic['schema'],
              encoding='utf-8') as schema_file:
        return json.load(schema_file)


TOPICS = load_topics()
TOPICS_WITH_SCHEMA = [topic for topic in TOPICS if topic['schema']]
TOPICS_WITH_SCHEMA_AND_KEY = [
    topic for topic in TOPICS_WITH_SCHEMA if topic['key']
]
GENERATOR_TOPICS = [
    topic for topic in TOPICS if topic['producer'] == 'generator'
]


def topic_name(topic):
    return topic['name']


@pytest.mark.parametrize('topic', TOPICS, ids=topic_name)
def test_the_topic_has_partitions_and_retention(topic):
    assert topic['partitions'] >= 1
    assert topic['retention_ms'] > 0


@pytest.mark.parametrize('topic', TOPICS_WITH_SCHEMA, ids=topic_name)
def test_the_schema_file_exists_and_is_valid(topic):
    fastavro.parse_schema(read_schema(topic))


@pytest.mark.parametrize('topic', TOPICS_WITH_SCHEMA_AND_KEY, ids=topic_name)
def test_the_key_is_a_field_of_the_schema(topic):
    field_names = [field['name'] for field in read_schema(topic)['fields']]
    assert topic['key'] in field_names


@pytest.mark.parametrize('topic', GENERATOR_TOPICS, ids=topic_name)
def test_the_topics_of_the_generator_declare_a_schema(topic):
    assert topic['schema']
