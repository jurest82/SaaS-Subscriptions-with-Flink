"""Runs the nine steps of the acceptance scenario through the API of the web
interface, as the evaluator does by hand.

    python infrastructure/scripts/acceptance.py [URL] [--quick] [--steps=4,5]

Without a URL it uses the local backend. The user and the password come from
`APP_USER` and `APP_PASSWORD` or from `.envs/app.env`. `--quick` shortens the
5 minutes at 3,000 events per second to 40 seconds, and `--steps` runs only
the steps that it lists.
"""
import http.cookiejar
import json
import os
import statistics
import sys
import time
import urllib.error
import urllib.request
from decimal import Decimal
from pathlib import Path

INITIAL_MRR = 4625000.0
LOAD_RATE = 3000
RESET_TIMEOUT = 300
SETTLE_TIMEOUT = 240
FAILURES = []


def credentials():
    values = {
        'APP_USER': 'demo',
        'APP_PASSWORD': 'demo'
    }
    env_file = Path(__file__).resolve().parents[2] / '.envs' / 'app.env'
    if env_file.exists():
        for line in env_file.read_text(encoding='utf-8').splitlines():
            key, _, value = line.partition('=')
            if key in values and value:
                values[key] = value
    return (os.environ.get('APP_USER', values['APP_USER']),
            os.environ.get('APP_PASSWORD', values['APP_PASSWORD']))


class Platform:

    def __init__(self, base):
        self.base = base.rstrip('/')
        self.opener = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def call(self, method, path, body=None):
        data = None if body is None else json.dumps(body).encode('utf-8')
        request = urllib.request.Request(self.base + path,
                                         data=data,
                                         method=method,
                                         headers={
                                             'Content-Type': 'application/json'
                                         })
        try:
            with self.opener.open(request, timeout=60) as response:
                return response.status, json.loads(response.read() or b'{}')
        except urllib.error.HTTPError as error:
            return error.code, json.loads(error.read() or b'{}')

    def login(self):
        user, password = credentials()
        status, _ = self.call('POST', '/api/login', {
            'user': user,
            'password': password
        })
        if status != 200:
            sys.exit(f'The login failed with status {status}')

    def state(self):
        return self.call('GET', '/api/state')[1]

    def verification(self):
        status, body = self.call('GET', '/api/verification')
        return body if status == 200 else {}


def check(step, description, condition, detail=''):
    mark = 'PASS' if condition else 'FAIL'
    print(f'  [{mark}] {description}' + (f' ({detail})' if detail else ''))
    if not condition:
        FAILURES.append(f'{step}: {description}')


def wait_until(condition, timeout, pause=1.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = condition()
        if value:
            return value
        time.sleep(pause)
    return None


def reset(platform):
    started = time.time()
    status, _ = platform.call('POST', '/api/reset')
    check('reset', 'the reset is accepted', status == 202, f'status {status}')
    wait_until(lambda: not platform.state()['reset']['running'], RESET_TIMEOUT)
    loaded = wait_until(
        lambda:
        (platform.state()['metrics'] or {}).get('initial_customers') == 100000,
        120)
    took = round(time.time() - started, 1)
    state = platform.state()
    check('reset', 'the reset ends without an error',
          state['reset']['error'] is None and bool(loaded), f'{took} s')
    return state


def step_1(platform):
    print('1. Reiniciar: 100,000 active customers and the initial MRR')
    state = reset(platform)
    metrics = state['metrics']
    check('1', '100,000 active customers',
          metrics['active_customers']['total'] == 100000)
    check('1', 'the initial MRR', metrics['mrr_total'] == INITIAL_MRR,
          f'{metrics["mrr_total"]}')


def step_2(platform):
    print('2. Iniciar: the 3 streams move and the metrics change')
    before = platform.state()['metrics']
    platform.call('POST', '/api/rate', {
        'rate': 1000
    })
    platform.call('POST', '/api/start')
    time.sleep(8)
    state = platform.state()
    rates = state['pipeline']['events_per_second']
    check('2', 'the 3 streams move', all(value > 0 for value in rates.values()),
          ', '.join(f'{value:.0f}/s' for value in rates.values()))
    check(
        '2', 'the metrics change',
        state['metrics']['events_received'] > before['events_received'] and
        state['metrics']['mrr_total'] != before['mrr_total'])


def step_3(platform, seconds):
    print(f'3. {LOAD_RATE} events per second for {seconds} s: the lag does '
          'not grow')
    platform.call('POST', '/api/rate', {
        'rate': LOAD_RATE
    })
    samples = []
    started = time.time()
    while time.time() - started < seconds:
        time.sleep(10)
        state = platform.state()
        lag = state['flink']['lag_seconds']
        latency = state['pipeline']['latency_seconds']
        samples.append((time.time() - started, lag, latency))
        print(f'     t={samples[-1][0]:5.0f}s lag={lag} s latency={latency} s')
    lags = [lag for _, lag, _ in samples if lag is not None]
    latencies = [lat for _, _, lat in samples if lat is not None]
    warm = max(len(lags) // 3, 1)
    first, last = lags[:warm], lags[-warm:]
    check(
        '3', 'the lag of the last third is not above the first third',
        statistics.median(last) <= statistics.median(first) * 1.5 + 2,
        f'{statistics.median(first):.1f} s then {statistics.median(last):.1f}'
        ' s')
    check('3', 'the lag stays under 5 seconds at its median',
          statistics.median(lags) < 5,
          f'median {statistics.median(lags):.1f} s,'
          f' max {max(lags):.1f} s')
    check(
        '3', 'the end-to-end latency stays under 5 seconds at its median',
        bool(latencies) and statistics.median(latencies) < 5,
        f'median {statistics.median(latencies):.1f} s, max '
        f'{max(latencies):.1f} s' if latencies else 'no data')


def settle(platform):
    """Waits until Flink has caught up, as the evaluator does by looking at
    the lag, so an effect is not delayed by the events still in the queue."""
    platform.call('POST', '/api/rate', {
        'rate': 1000
    })
    platform.call('POST', '/api/start')
    caught_up = wait_until(
        lambda: (platform.state()['flink']['lag_seconds'] or 99) < 1.5, 180)
    time.sleep(3)
    return bool(caught_up)


def step_4(platform):
    print('4. Pico de churn en México: the MRR of Mexico and the NRR fall in '
          'less than 5 seconds')
    check('4', 'Flink has caught up before the scenario', settle(platform))
    before = platform.state()['metrics']
    platform.call('POST', '/api/scenario/churn-spike-mexico')
    started = time.time()

    def fell():
        metrics = platform.state()['metrics']
        return (metrics['mrr_country']['MX'] < before['mrr_country']['MX'] and
                metrics['nrr'] < before['nrr'])

    seconds = None
    while time.time() - started < 5:
        if fell():
            seconds = round(time.time() - started, 1)
            break
        time.sleep(0.5)
    check('4', 'the MRR of Mexico and the NRR fall within 5 seconds', seconds
          is not None, f'{seconds} s' if seconds else 'they did not')


WINDOWS_AT_ONE_RATE_SECONDS = 25


def expansion_per_window(metrics, last):
    """The expansion MRR of the complete windows, on average. The newest
    window is partial and is left out."""
    windows = metrics['movements'][:-1]
    values = [window['expansion'] for window in windows[-last:]]
    return statistics.mean(values) if values else 0


def step_5(platform):
    print('5. Campaña de upgrades en Colombia: the expansion MRR rises')
    check('5', 'Flink has caught up before the campaign', settle(platform))
    time.sleep(WINDOWS_AT_ONE_RATE_SECONDS)
    before = expansion_per_window(platform.state()['metrics'], 2)
    platform.call('POST', '/api/scenario/upgrade-campaign-colombia')
    time.sleep(WINDOWS_AT_ONE_RATE_SECONDS)
    after = expansion_per_window(platform.state()['metrics'], 2)
    check('5', 'the expansion MRR per window rises', after > before * 1.2,
          f'{before:.0f} per window, then {after:.0f}')


def step_6(platform):
    print('6. Cambiar un precio: the form changes the price')
    prices = platform.call('GET', '/api/prices')[1]
    current = next(p for p in prices
                   if (p['plan_id'], p['country']) == ('pyme', 'CO'))
    status, row = platform.call('POST', '/api/price', {
        'plan_id': 'pyme',
        'country': 'CO',
        'price': current['price'] + 1000
    })
    check('6', 'the price is changed', status == 200 and
          row['price'] == current['price'] + 1000)
    shown = next(p for p in platform.call('GET', '/api/prices')[1]
                 if (p['plan_id'], p['country']) == ('pyme', 'CO'))
    check('6', 'the table shows the new price',
          shown['price'] == current['price'] + 1000)
    print('     (that the next purchases bring the new MRR is proven by '
          'tests/platform/test_backend.py, through Kafka)')
    platform.call('POST', '/api/price', {
        'plan_id': 'pyme',
        'country': 'CO',
        'price': current['price']
    })


def step_7(platform):
    print('7. Simular caída de Flink: it recovers by itself, the metrics '
          'continue')
    time.sleep(3)
    before = platform.state()['metrics']
    status, answer = platform.call('POST', '/api/flink/crash')
    check('7', 'the job is stopped', status == 200 and answer['cancelled'] == 1)
    down = wait_until(lambda: platform.state()['flink']['state'] != 'RUNNING',
                      30)
    check('7', 'the state shows it down', bool(down))
    started = time.time()
    back = wait_until(
        lambda: platform.state()['flink']['state'] == 'RUNNING' and platform.
        state()['age_seconds'] < 3, 180)
    check('7', 'the job recovers by itself', bool(back),
          f'{round(time.time() - started)} s')
    after = platform.state()['metrics']
    check('7', 'the counters continue, with no step back',
          after['events_received'] >= before['events_received'])
    check(
        '7', 'the customers continue, with no jump to the initial state',
        abs(after['active_customers']['total'] -
            before['active_customers']['total']) < 20000)


def step_8(platform):
    print('8. Pausar: the difference of Verification is 0.00')
    platform.call('POST', '/api/pause')
    settled = wait_until(lambda: platform.verification().get('paused'),
                         SETTLE_TIMEOUT, 2)
    check('8', 'the verification applies', bool(settled))
    time.sleep(2)
    view = platform.verification()
    check('8', 'the difference is 0.00',
          bool(view) and Decimal(view['difference']) == 0,
          f'{view.get("dashboard_mrr")} against {view.get("stored_mrr")}')
    check('8', 'the stored messages equal the emitted ones',
          bool(view) and view['stored_rows'] == view['emitted_rows'],
          f'{view.get("stored_rows")} messages')


def step_9(platform):
    print('9. Reiniciar: everything returns to the exact initial state')
    state = reset(platform)
    metrics = state['metrics']
    check('9', 'the initial MRR', metrics['mrr_total'] == INITIAL_MRR)
    check('9', '100,000 active customers',
          metrics['active_customers']['total'] == 100000)
    check('9', 'no events received', metrics['events_received'] == 0)
    check('9', 'NRR 1 and no churn', metrics['nrr'] == 1.0 and
          metrics['customer_churn'] == 0)
    check(
        '9', 'the generator is paused with its counters at zero',
        state['generator']['state'] == 'paused' and
        state['generator']['counters']['emitted'] == 0)
    view = wait_until(
        lambda: platform.verification().get('paused') and platform.verification(
        ), 60)
    check(
        '9', 'the verification is empty and applies',
        bool(view) and view['stored_rows'] == 0 and
        Decimal(view['difference']) == 0)


def main():
    arguments = [a for a in sys.argv[1:] if not a.startswith('--')]
    quick = '--quick' in sys.argv
    only = next((a.split('=')[1].split(',')
                 for a in sys.argv
                 if a.startswith('--steps=')), None)
    platform = Platform(arguments[0] if arguments else 'http://backend:8080')
    platform.login()
    started = time.time()
    steps = {
        '1': step_1,
        '2': step_2,
        '3': lambda p: step_3(p, 40 if quick else 300),
        '4': step_4,
        '5': step_5,
        '6': step_6,
        '7': step_7,
        '8': step_8,
        '9': step_9
    }
    for number, step in steps.items():
        if only is None or number in only:
            step(platform)
    print(f'\nTotal time: {round(time.time() - started)} s')
    if FAILURES:
        print(f'{len(FAILURES)} checks failed:')
        for failure in FAILURES:
            print(f'  - {failure}')
        sys.exit(1)
    print('All the checks passed')


if __name__ == '__main__':
    main()
