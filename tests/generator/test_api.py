import json
import random
import threading
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest
from fakes import FakePublisher

from generator.api import make_server
from generator.emitter import Emitter
from generator.engine import Engine


@pytest.fixture(name='base_url')
def fixture_base_url():
    emitter = Emitter(Engine(random.Random(5)), FakePublisher())
    server = make_server(emitter, 0)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f'http://127.0.0.1:{server.server_address[1]}'
    server.shutdown()
    server.server_close()


def call(base_url, method, path, body=None):
    data = body if isinstance(
        body,
        bytes) else json.dumps(body).encode() if body is not None else None
    request = Request(base_url + path, data=data, method=method)
    try:
        with urlopen(request, timeout=30) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)


def test_the_status_of_a_new_generator(base_url):
    status, body = call(base_url, 'GET', '/status')
    assert status == 200
    assert body['state'] == 'paused'
    assert body['rate'] == 1000
    assert body['total_active_customers'] == 100000
    assert body['scenarios'] == []


def test_start_and_pause(base_url):
    assert call(base_url, 'POST', '/start')[1]['state'] == 'running'
    assert call(base_url, 'POST', '/pause')[1]['state'] == 'paused'


def test_extend_restarts_the_count_of_the_continuous_run(base_url):
    call(base_url, 'POST', '/start')
    status, body = call(base_url, 'POST', '/extend')
    assert status == 200
    assert body['state'] == 'running'
    assert body['run_seconds'] < 5
    assert body['pause_after_seconds'] > body['warn_after_seconds']
    call(base_url, 'POST', '/pause')


def test_the_rate_is_changed_and_validated(base_url):
    assert call(base_url, 'POST', '/rate', {
        'rate': 2500
    })[1]['rate'] == 2500

    status, body = call(base_url, 'POST', '/rate', {
        'rate': 50
    })
    assert status == 400
    assert '100' in body['error'] and '3000' in body['error']
    assert call(base_url, 'POST', '/rate', {})[0] == 400
    assert call(base_url, 'POST', '/rate', b'not json')[0] == 400
    assert call(base_url, 'GET', '/status')[1]['rate'] == 2500


def test_a_scenario_is_started_by_name(base_url):
    status, body = call(base_url, 'POST', '/scenario', {
        'name': 'upgrade-campaign-colombia'
    })
    assert status == 200
    assert body['scenarios'][0]['name'] == 'upgrade-campaign-colombia'
    assert call(base_url, 'POST', '/scenario', {
        'name': 'x'
    })[0] == 400


def test_reset_leaves_the_generator_paused(base_url):
    call(base_url, 'POST', '/start')
    status, body = call(base_url, 'POST', '/reset')
    assert status == 200
    assert body['state'] == 'paused'


def test_an_unknown_path_is_not_found(base_url):
    assert call(base_url, 'GET', '/nothing')[0] == 404
    assert call(base_url, 'POST', '/nothing')[0] == 404
