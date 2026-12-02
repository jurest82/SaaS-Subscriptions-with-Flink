# pylint: disable=duplicate-code
import json
import os
import time
from decimal import Decimal
from http.cookiejar import CookieJar
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import (HTTPCookieProcessor, HTTPRedirectHandler, Request,
                            build_opener)

import pytest

from conftest import end_offsets
from test_flink_job import (JOB_WAIT_SECONDS, make_event, new_customer,
                            offsets_now, outputs, running_job, send, wait_for)

BACKEND_URL = os.environ.get('BACKEND_URL', 'http://backend:8080')
APP_ENV = Path(__file__).resolve().parents[2] / '.envs' / 'app.env'


def credentials():
    """The user and the password of the backend: the environment, then
    `.envs/app.env`, which the backend container reads too, then the demo."""
    values = {
        'APP_USER': 'demo',
        'APP_PASSWORD': 'demo'
    }
    if APP_ENV.exists():
        for line in APP_ENV.read_text(encoding='utf-8').splitlines():
            key, _, value = line.partition('=')
            if key in values and value:
                values[key] = value
    return (os.environ.get('APP_USER', values['APP_USER']),
            os.environ.get('APP_PASSWORD', values['APP_PASSWORD']))


USER, PASSWORD = credentials()
RESET_WAIT_SECONDS = 300
INITIAL_MRR = 4625000.0


class NoRedirect(HTTPRedirectHandler):

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # pylint: disable=unused-argument,too-many-arguments,too-many-positional-arguments
        return None


class Client:

    def __init__(self):
        self.jar = CookieJar()
        self.opener = build_opener(HTTPCookieProcessor(self.jar), NoRedirect)

    def call(self, method, path, body=None, timeout=60):
        data = None if body is None else json.dumps(body).encode('utf-8')
        request = Request(BACKEND_URL + path,
                          data=data,
                          method=method,
                          headers={
                              'Content-Type': 'application/json'
                          })
        try:
            with self.opener.open(request, timeout=timeout) as response:
                return response.status, json.loads(response.read() or b'{}')
        except HTTPError as error:
            try:
                body = json.loads(error.read() or b'{}')
            except ValueError:
                body = {}
            return error.code, body

    def login(self, user=USER, password=PASSWORD):
        return self.call('POST', '/api/login', {
            'user': user,
            'password': password
        })[0]

    def state(self):
        status, body = self.call('GET', '/api/state')
        assert status == 200
        return body


@pytest.fixture(name='client')
def fixture_client():
    wait_for('The membership job is not running', running_job)
    client = Client()
    assert client.login() == 200
    wait_for('The backend has no metrics', lambda: client.state()['metrics'])
    return client


def test_the_api_needs_a_session_and_the_login_gives_one():
    anonymous = Client()
    assert anonymous.call('GET', '/api/state')[0] == 401
    assert anonymous.call('POST', '/api/start')[0] == 401
    assert anonymous.call('POST', '/api/reset')[0] == 401
    assert anonymous.login(password='wrong') == 401
    assert anonymous.call('GET', '/api/state')[0] == 401

    assert anonymous.login() == 200
    assert anonymous.call('GET', '/api/state')[0] == 200

    assert anonymous.call('POST', '/api/logout')[0] == 200
    assert anonymous.call('GET', '/api/state')[0] == 401


def test_the_pages_redirect_to_the_login_when_there_is_no_session():
    anonymous = Client()
    request = Request(BACKEND_URL + '/')
    with pytest.raises(HTTPError) as redirected:
        anonymous.opener.open(request, timeout=10)
    assert redirected.value.code == 307
    assert redirected.value.headers['Location'].endswith('/login')
    with anonymous.opener.open(Request(BACKEND_URL + '/login'),
                               timeout=10) as page:
        assert page.status == 200
        assert b'password' in page.read()


def test_the_dashboard_is_served_with_its_four_sections_and_its_files(client):
    with client.opener.open(Request(BACKEND_URL + '/'), timeout=10) as page:
        html = page.read().decode('utf-8')
    for section in ('id="control"', 'id="pipeline"', 'id="metrics"',
                    'id="verification"'):
        assert section in html
    for path, kind in (('/static/app.js', 'javascript'), ('/static/view.js',
                                                          'javascript'),
                       ('/static/app.css',
                        'css'), ('/static/vendor/chart.umd.js', 'javascript')):
        with client.opener.open(Request(BACKEND_URL + path),
                                timeout=10) as asset:
            assert asset.status == 200
            assert kind in asset.headers['Content-Type']
            assert len(asset.read()) > 1000


def test_the_stream_sends_the_state_with_the_seven_metrics(client):
    request = Request(BACKEND_URL + '/api/stream')
    events = []
    with client.opener.open(request, timeout=15) as stream:
        while len(events) < 2:
            line = stream.readline().decode('utf-8')
            if line.startswith('data: '):
                events.append(json.loads(line[6:]))

    state = events[-1]
    metrics = state['metrics']
    for key in ('mrr_total', 'mrr_country', 'mrr_plan', 'active_customers',
                'arpa', 'nrr', 'customer_churn', 'quick_ratio', 'movements'):
        assert key in metrics
    assert state['age_seconds'] < 5
    assert state['flink']['state'] == 'RUNNING'
    assert set(state['pipeline']['events_per_second']) == {
        'membership_events', 'membership_events_enriched', 'mrr_movements'
    }


def test_the_controls_reach_the_generator_and_a_bad_request_is_refused(client):
    assert client.call('POST', '/api/rate', {
        'rate': 50
    })[0] == 400
    assert client.call('POST', '/api/rate', {
        'rate': 9999
    })[0] == 400
    assert client.call('POST', '/api/scenario/does-not-exist')[0] == 400

    status, generator = client.call('POST', '/api/rate', {
        'rate': 100
    })
    assert (status, generator['rate']) == (200, 100)
    try:
        assert client.call('POST', '/api/start')[1]['state'] == 'running'
        status, extended = client.call('POST', '/api/extend')
        assert (status, extended['state']) == (200, 'running')
        assert extended['run_seconds'] < 30
        assert extended['pause_after_seconds'] > extended['warn_after_seconds']
        status, generator = client.call('POST',
                                        '/api/scenario/churn-spike-mexico')
        assert status == 200
        assert generator['scenarios'][0]['name'] == 'churn-spike-mexico'
        wait_for('The state shows the generator running',
                 lambda: client.state()['generator']['state'] == 'running', 10)
        wait_for(
            'The backend sees the events', lambda: client.state()['pipeline'][
                'events_per_second']['membership_events'] > 0, 20)
    finally:
        client.call('POST', '/api/pause')
    assert client.state()['generator']['state'] in ('paused', 'running')
    wait_for('The state shows the generator paused',
             lambda: client.state()['generator']['state'] == 'paused', 10)


def test_a_price_change_through_the_backend_reaches_the_next_purchase(
        client, registry):
    try:
        assert client.call('POST', '/api/price', {
            'plan_id': 'pyme',
            'country': 'CO',
            'price': 0
        })[0] == 400
        assert client.call('POST', '/api/price', {
            'plan_id': 'gold',
            'country': 'CO',
            'price': 10
        })[0] == 400

        status, row = client.call('POST', '/api/price', {
            'plan_id': 'pyme',
            'country': 'CO',
            'price': 120000
        })
        assert (status, row['price']) == (200, 120000.0)
        shown = [
            p for p in client.call('GET', '/api/prices')[1]
            if (p['plan_id'], p['country']) == ('pyme', 'CO')
        ]
        assert shown[0]['price'] == 120000.0

        time.sleep(4)
        customer = new_customer()
        offsets = offsets_now()
        send(registry, [make_event(customer, 'purchase', 'pyme', country='CO')])
        enriched, _ = outputs(registry, offsets, {customer})
    finally:
        client.call('POST', '/api/price', {
            'plan_id': 'pyme',
            'country': 'CO',
            'price': 100000
        })
    assert enriched[0]['new_price_local'] == Decimal('120000.00')


def settled(client):
    state = client.state()
    return (state['flink']['state'] == 'RUNNING' and
            state['age_seconds'] < 3 and state['flink']['lag_events'] == 0)


def reset_and_wait(client):
    status, first = client.call('POST', '/api/reset')
    assert (status, first['running']) == (202, True)
    wait_for('The reset did not finish',
             lambda: not client.state()['reset']['running'], RESET_WAIT_SECONDS)
    assert client.state()['reset']['error'] is None
    wait_for('The metrics are the initial ones',
             lambda: client.state()['metrics']['initial_customers'] == 100000,
             60)


def verification(client):
    status, body = client.call('GET', '/api/verification')
    return body if status == 200 else None


def settled_verification(client, timeout=180):
    """The verification once it applies, and still the same two seconds
    later: the generator is paused and Flink and the verifier are up to
    date."""
    wait_for('The verification did not settle', lambda:
             (verification(client) or {}).get('paused'), timeout)
    time.sleep(2)
    return wait_for(
        'The verification did not stay settled', lambda:
        (verification(client) or {}).get('paused') and verification(client),
        timeout)


@pytest.mark.slow
def test_the_backend_brings_the_job_down_and_it_comes_back_by_itself(client):
    wait_for('The job is not settled', lambda: settled(client), 120)
    time.sleep(3)
    before = client.state()['metrics']

    status, answer = client.call('POST', '/api/flink/crash')
    assert (status, answer['cancelled']) == (200, 1)
    wait_for('The state shows the job down',
             lambda: client.state()['flink']['state'] != 'RUNNING', 30)
    wait_for(
        'The job did not come back',
        lambda: client.state()['flink']['state'] == 'RUNNING' and client.state(
        )['metrics'], JOB_WAIT_SECONDS)
    wait_for('The metrics are fresh again',
             lambda: client.state()['age_seconds'] < 3, 60)

    after = client.state()['metrics']
    assert after['events_received'] >= before['events_received']
    assert after['mrr_total'] == before['mrr_total']


@pytest.mark.slow
def test_verification_is_zero_after_a_pause_even_with_a_flink_failure(client):
    reset_and_wait(client)
    start = settled_verification(client)
    assert start['stored_rows'] == 0
    assert Decimal(start['difference']) == 0

    assert client.call('POST', '/api/rate', {
        'rate': 1000
    })[0] == 200
    assert client.call('POST', '/api/start')[0] == 200
    try:
        time.sleep(5)
        assert client.call('POST', '/api/flink/crash')[1]['cancelled'] == 1
        wait_for(
            'The job did not come back', lambda: client.state()['flink'][
                'state'] == 'RUNNING' and client.state()['age_seconds'] < 3,
            JOB_WAIT_SECONDS)
        time.sleep(8)
        running = verification(client)
        assert running['paused'] is False
    finally:
        client.call('POST', '/api/pause')

    result = settled_verification(client)
    assert Decimal(result['difference']) == 0
    assert result['stored_rows'] == result['emitted_rows'] > 5000
    assert Decimal(result['stored_mrr']) != Decimal(INITIAL_MRR)
    assert Decimal(result['stored_mrr']) == Decimal(result['dashboard_mrr'])


@pytest.mark.slow
def test_reset_leaves_the_exact_initial_state(client):
    wait_for('The job is not settled', lambda: settled(client), 120)
    client.call('POST', '/api/rate', {
        'rate': 500
    })
    client.call('POST', '/api/start')
    time.sleep(10)
    client.call('POST', '/api/pause')
    assert client.call('POST', '/api/price', {
        'plan_id': 'pro',
        'country': 'MX',
        'price': 1500
    })[0] == 200
    wait_for(
        'Flink did not process the events', lambda: settled(client) and client.
        state()['metrics']['events_received'] > 1000, 90)

    status, first = client.call('POST', '/api/reset')
    assert (status, first['running']) == (202, True)
    assert client.call('POST', '/api/reset')[0] == 409
    wait_for('The reset did not finish',
             lambda: not client.state()['reset']['running'], RESET_WAIT_SECONDS)

    state = client.state()
    assert state['reset']['error'] is None
    print(f'\nreset took {state["reset"]["duration_seconds"]} seconds')
    wait_for('The metrics are the initial ones',
             lambda: client.state()['metrics']['initial_customers'] == 100000,
             60)
    metrics = client.state()['metrics']
    assert metrics['mrr_total'] == INITIAL_MRR
    assert metrics['active_customers']['total'] == 100000
    assert metrics['active_customers']['MX'] == 45000
    assert metrics['events_received'] == 0
    assert metrics['duplicates_discarded'] == 0
    assert metrics['nrr'] == 1.0
    assert metrics['customer_churn'] == 0
    assert metrics['movements'] == []
    assert metrics['quick_ratio'] is None

    generator = client.state()['generator']
    assert generator['state'] == 'paused'
    assert generator['counters'] == {
        'emitted': 0,
        'late': 0,
        'duplicates': 0
    }
    prices = {
        (p['plan_id'], p['country']): p['price']
        for p in client.call('GET', '/api/prices')[1]
    }
    assert prices[('pro', 'MX')] == 1000.0
    assert sum(end_offsets('membership_events').values()) == 0
    assert sum(end_offsets('customers_initial').values()) == 100000
    emptied = settled_verification(client)
    assert emptied['stored_rows'] == 0
    assert Decimal(emptied['difference']) == 0
    assert Decimal(emptied['stored_mrr']) == Decimal(INITIAL_MRR)
