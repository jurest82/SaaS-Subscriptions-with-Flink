import os
from pathlib import Path

import yaml
from confluent_kafka.admin import AdminClient, NewTopic

TOPICS_FILE = Path(__file__).resolve().parents[1] / 'contracts' / 'topics.yml'


def load_config(path=TOPICS_FILE):
    with open(path, encoding='utf-8') as topics_file:
        return yaml.safe_load(topics_file)


def build_new_topics(config):
    return [
        NewTopic(topic['name'],
                 num_partitions=topic['partitions'],
                 replication_factor=config['replication_factor'],
                 config={
                     'retention.ms': str(topic['retention_ms'])
                 }) for topic in config['topics']
    ]


def create_topics(admin, config):
    existing = set(admin.list_topics(timeout=30).topics)
    new_topics = [
        topic for topic in build_new_topics(config)
        if topic.topic not in existing
    ]
    if not new_topics:
        return []
    for future in admin.create_topics(new_topics).values():
        future.result()
    return [topic.topic for topic in new_topics]


def main():
    bootstrap_servers = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    admin = AdminClient({
        'bootstrap.servers': bootstrap_servers
    })
    created = create_topics(admin, load_config())
    print(f'Created topics: {created}')


if __name__ == '__main__':
    main()
