import pytest
from confluent_kafka.admin import ConfigResource

from conftest import wait_until

from common.kafka_topics import create_topics, load_config

CONFIG = load_config()
TOPIC_NAMES = {topic['name']
               for topic in CONFIG['topics']}


@pytest.fixture(name='topics_created', autouse=True, scope='module')
def fixture_topics_created(kafka_admin):

    def check():
        existing = set(kafka_admin.list_topics(timeout=5).topics)
        assert TOPIC_NAMES <= existing

    wait_until(check, 'The topics of topics.yml')


@pytest.mark.parametrize('topic',
                         CONFIG['topics'],
                         ids=lambda topic: topic['name'])
def test_the_topic_exists_with_its_partitions_and_retention(kafka_admin, topic):
    metadata = kafka_admin.list_topics(topic['name'], timeout=10)
    assert len(metadata.topics[topic['name']].partitions) == topic['partitions']

    resource = ConfigResource(ConfigResource.Type.TOPIC, topic['name'])
    configs = kafka_admin.describe_configs([resource])[resource].result()
    assert configs['retention.ms'].value == str(topic['retention_ms'])


def test_creating_the_topics_again_creates_nothing(kafka_admin):
    assert not create_topics(kafka_admin, CONFIG)
