import json
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import psycopg
from confluent_kafka import (ConsumerGroupTopicPartitions, Consumer,
                             KafkaException, TopicPartition)
from confluent_kafka.admin import AdminClient

from common.kafka_topics import create_topics, load_config

JOB_NAME = 'membership'
TERMINAL_STATES = ('CANCELED', 'FAILED', 'FINISHED')
CONSUMER_GROUP = 'flink-job'
SEED = Path(__file__).resolve().parents[1] / 'db' / 'seed.sql'
TOPIC_WAIT_SECONDS = 60


class ApiError(Exception):

    def __init__(self, status, body):
        super().__init__(f'{status}: {body}')
        self.status = status
        self.body = body


def call(method, url, body=None, timeout=10):
    data = None if body is None else json.dumps(body).encode('utf-8')
    request = Request(url,
                      data=data,
                      method=method,
                      headers={
                          'Content-Type': 'application/json'
                      })
    try:
        with urlopen(request, timeout=timeout) as response:
            return json.loads(response.read() or b'{}')
    except HTTPError as error:
        try:
            detail = json.loads(error.read() or b'{}')
        except ValueError:
            detail = {}
        raise ApiError(error.code, detail) from error


class GeneratorClient:

    def __init__(self, url):
        self.url = url

    def status(self):
        return call('GET', f'{self.url}/status')

    def post(self, path, body=None):
        return call('POST', f'{self.url}{path}', body, timeout=120)


class VerifierClient:

    def __init__(self, url):
        self.url = url

    def summary(self, exact=False):
        suffix = '?exact=1' if exact else ''
        return call('GET', f'{self.url}/summary{suffix}', timeout=30)

    def post(self, path):
        return call('POST', f'{self.url}{path}', timeout=60)


class FlinkClient:

    def __init__(self, rest_url):
        self.rest_url = rest_url

    def live_jobs(self):
        jobs = call('GET', f'{self.rest_url}/jobs/overview')['jobs']
        return [
            job for job in jobs
            if job['name'] == JOB_NAME and job['state'] not in TERMINAL_STATES
        ]

    def state(self):
        live = self.live_jobs()
        if live:
            return live[0]['state']
        return 'NO JOB'

    def cancel_all(self):
        live = self.live_jobs()
        for job in live:
            call('PATCH', f'{self.rest_url}/jobs/{job["jid"]}?mode=cancel')
        return len(live)


class Database:

    def __init__(self, url):
        self.url = url

    def prices(self):
        with psycopg.connect(self.url, autocommit=True) as connection:
            rows = connection.execute(
                'SELECT plan_id, country, currency, monthly_price, updated_at '
                'FROM plans ORDER BY country, monthly_price').fetchall()
        return [{
            'plan_id': plan,
            'country': country,
            'currency': currency,
            'price': float(price),
            'updated_at': updated_at.isoformat()
        } for plan, country, currency, price, updated_at in rows]

    def update_price(self, plan_id, country, price):
        with psycopg.connect(self.url, autocommit=True) as connection:
            row = connection.execute(
                'UPDATE plans SET monthly_price = %s '
                'WHERE plan_id = %s AND country = %s '
                'RETURNING plan_id, country, currency, monthly_price, '
                'updated_at', (price, plan_id, country)).fetchone()
        if row is None:
            return None
        return {
            'plan_id': row[0],
            'country': row[1],
            'currency': row[2],
            'price': float(row[3]),
            'updated_at': row[4].isoformat()
        }

    def restore_seed(self):
        with psycopg.connect(self.url, autocommit=True) as connection:
            connection.execute(SEED.read_text(encoding='utf-8'))


class KafkaOps:

    def __init__(self, bootstrap_servers):
        self.bootstrap_servers = bootstrap_servers
        self.admin = AdminClient({
            'bootstrap.servers': bootstrap_servers
        })
        self.consumer = None
        self.on_cleared = None

    def lag(self, group=CONSUMER_GROUP):
        if self.consumer is None:
            self.consumer = Consumer({
                'bootstrap.servers': self.bootstrap_servers,
                'group.id': 'backend-lag-probe',
                'enable.auto.commit': False
            })
        result = self.admin.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(group)])[group].result(timeout=5)
        total = 0
        for partition in result.topic_partitions:
            if partition.offset < 0:
                continue
            end = self.consumer.get_watermark_offsets(TopicPartition(
                partition.topic, partition.partition),
                                                      timeout=5,
                                                      cached=False)[1]
            total += max(end - partition.offset, 0)
        return total

    def clear_topics(self):
        config = load_config()
        names = [topic['name'] for topic in config['topics']]
        for future in self.admin.delete_topics(names,
                                               operation_timeout=30).values():
            try:
                future.result()
            except KafkaException:
                pass
        self._wait(lambda: not set(names) & set(
            self.admin.list_topics(timeout=10).topics))
        self._wait(lambda: self._create(config))
        if self.on_cleared:
            self.on_cleared()

    @staticmethod
    def _wait(condition):
        deadline = time.time() + TOPIC_WAIT_SECONDS
        while time.time() < deadline:
            try:
                if condition():
                    return
            except KafkaException:
                pass
            time.sleep(0.5)
        raise TimeoutError('Kafka did not finish with the topics in time')

    def _create(self, config):
        create_topics(self.admin, config)
        names = {topic['name']
                 for topic in config['topics']}
        return names <= set(self.admin.list_topics(timeout=10).topics)
