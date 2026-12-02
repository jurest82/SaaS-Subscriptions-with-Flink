import json
import threading
from urllib.request import Request, urlopen

import pytest

from verifier.api import CACHE_SECONDS, make_server


class FakeStore:

    def __init__(self):
        self.calls = []

    def summary(self):
        self.calls.append('fast')
        return {
            'rows': 1,
            'sum': '1.00'
        }

    def exact_summary(self):
        self.calls.append('exact')
        return {
            'rows': 2,
            'sum': '2.00'
        }


class FakeCollector:

    def __init__(self):
        self.restarts = []

    def restart(self, clear=False):
        self.restarts.append(clear)


class Clock:

    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


@pytest.fixture(name='running')
def fixture_running():
    store, collector, clock = FakeStore(), FakeCollector(), Clock()
    server = make_server(store, collector, 0, clock=clock)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f'http://127.0.0.1:{server.server_address[1]}'
    yield base, store, collector, clock
    server.shutdown()


def get(url):
    with urlopen(url, timeout=5) as response:
        return json.loads(response.read())


def test_the_fast_summary_does_not_read_the_table(running):
    base, store, _, _ = running

    assert get(f'{base}/summary') == {
        'rows': 1,
        'sum': '1.00'
    }
    assert store.calls == ['fast']


def test_the_exact_summary_is_asked_for_with_a_parameter(running):
    base, store, _, _ = running

    assert get(f'{base}/summary?exact=1') == {
        'rows': 2,
        'sum': '2.00'
    }
    assert store.calls == ['exact']


def test_a_summary_is_reused_until_its_time_is_over(running):
    base, store, _, clock = running

    get(f'{base}/summary')
    get(f'{base}/summary')
    assert store.calls == ['fast']

    clock.now += CACHE_SECONDS['fast'] + 0.1
    get(f'{base}/summary')
    assert store.calls == ['fast', 'fast']


def test_a_reset_clears_the_store_through_the_collector_and_the_cache(running):
    base, store, collector, _ = running
    get(f'{base}/summary')

    request = Request(f'{base}/reset', data=b'', method='POST')
    with urlopen(request, timeout=5) as response:
        assert response.status == 200

    assert collector.restarts == [True]
    get(f'{base}/summary')
    assert store.calls.count('fast') == 3
