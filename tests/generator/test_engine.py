import random
from collections import Counter
from datetime import datetime, timedelta, timezone

import pytest

from generator.engine import Engine
from generator.population import PLANS, build_initial_customers

START = datetime(2026, 1, 15, 10, 0, tzinfo=timezone.utc)


class Model:

    def __init__(self):
        self.active = {
            c['customer_id']: (c['country'], c['segment'], c['plan_id'])
            for c in build_initial_customers()
        }
        self.known = set(self.active)

    def apply(self, event):
        customer_id = event['customer_id']
        kind = event['event_type']
        if kind == 'purchase':
            assert customer_id not in self.known, 'a purchase reuses a customer'
            assert event['plan_id'] in PLANS
            self.known.add(customer_id)
            self.active[customer_id] = (event['country'], event['segment'],
                                        event['plan_id'])
            return
        assert customer_id in self.active, f'{kind} of an inactive customer'
        country, segment, plan = self.active[customer_id]
        assert (event['country'], event['segment']) == (country, segment)
        if kind == 'churn':
            assert event['plan_id'] is None
            del self.active[customer_id]
            return
        index = PLANS.index(plan) + (1 if kind == 'upgrade' else -1)
        assert 0 <= index < len(PLANS), f'{kind} from the plan {plan}'
        assert event['plan_id'] == PLANS[index]
        self.active[customer_id] = (country, segment, event['plan_id'])


def simulate(engine, seconds, rate, model=None, offset=0):
    events = []
    for index in range(offset * rate, (offset + seconds) * rate):
        event = engine.generate(START + timedelta(seconds=index / rate))
        if model:
            model.apply(event)
        events.append(event)
    return events


def share(events, country, event_type):
    of_country = [e for e in events if e['country'] == country]
    return sum(e['event_type'] == event_type
               for e in of_country) / len(of_country)


def test_every_event_is_coherent():
    events = simulate(Engine(random.Random(1)), 50, 3000, Model())
    assert {e['event_type']
            for e in events} == {'purchase', 'upgrade', 'downgrade', 'churn'}


def test_the_events_stay_coherent_when_a_scenario_empties_a_country():
    engine = Engine(random.Random(2))
    engine.start_scenario('churn-spike-mexico', START)
    engine.start_scenario('upgrade-campaign-colombia', START)
    simulate(engine, 60, 3000, Model())

    status = engine.status(START + timedelta(seconds=59.9))
    limited = {
        s['name']: s['limited']
        for s in status['scenarios']
    }
    assert limited['churn-spike-mexico']
    assert status['active_customers']['MX'] < 450


def test_the_mix_is_30_30_25_15():
    events = simulate(Engine(random.Random(3)), 100, 1000)
    counts = Counter(e['event_type'] for e in events)
    for kind, expected in {
            'purchase': 0.30,
            'upgrade': 0.30,
            'downgrade': 0.25,
            'churn': 0.15
    }.items():
        assert counts[kind] / len(events) == pytest.approx(expected, abs=0.01)


def test_late_events_and_duplicates():
    engine = Engine(random.Random(4))
    events = simulate(engine, 100, 1000)
    messages = engine.drain()
    kinds = Counter(kind for _, _, kind in messages)

    assert kinds['late'] / len(events) == pytest.approx(0.03, abs=0.004)
    assert kinds['duplicate'] / len(events) == pytest.approx(0.01, abs=0.002)
    assert (engine.late, engine.duplicates) == (kinds['late'],
                                                kinds['duplicate'])

    originals = {}
    for deliver_at, event, kind in messages:
        delay = (deliver_at - event['event_time']).total_seconds()
        if kind == 'on_time':
            originals[event['event_id']] = event
            assert delay == 0
        elif kind == 'late':
            originals[event['event_id']] = event
            assert 1 <= delay <= 30
        else:
            assert 0 <= delay <= 30
    assert len(originals) == len(events)
    for _, event, kind in messages:
        if kind == 'duplicate':
            assert event == originals[event['event_id']]


def test_the_churn_spike_takes_80_percent_of_the_events_of_mexico():
    engine = Engine(random.Random(5))
    engine.start_scenario('churn-spike-mexico', START)
    during = simulate(engine, 60, 1000)
    status = engine.status(START + timedelta(seconds=59.9))
    after = simulate(engine, 60, 1000, offset=60)

    assert not status['scenarios'][0]['limited']
    assert share(during, 'MX', 'churn') == pytest.approx(0.8, abs=0.03)
    assert share(during, 'CO', 'churn') == pytest.approx(0.15, abs=0.03)
    assert share(after, 'MX', 'churn') == pytest.approx(0.15, abs=0.03)


def test_the_upgrade_campaign_takes_80_percent_of_the_events_of_colombia():
    engine = Engine(random.Random(6))
    engine.start_scenario('upgrade-campaign-colombia', START)
    events = simulate(engine, 60, 1000)

    assert share(events, 'CO', 'upgrade') == pytest.approx(0.8, abs=0.03)
    assert share(events, 'MX', 'upgrade') == pytest.approx(0.3, abs=0.03)


def test_an_unknown_scenario_is_rejected():
    with pytest.raises(ValueError):
        Engine(random.Random(7)).start_scenario('unknown', START)


def test_reset_restores_the_initial_state():
    engine = Engine(random.Random(8))
    engine.start_scenario('churn-spike-mexico', START)
    simulate(engine, 10, 1000)
    engine.reset()

    status = engine.status(START)
    assert status['active_customers'] == {
        'MX': 45000,
        'CO': 35000,
        'DO': 20000
    }
    assert status['scenarios'] == []
    assert status['counters'] == {
        'emitted': 0,
        'late': 0,
        'duplicates': 0
    }
    assert engine.drain() == []
    assert len(engine.customers) == 100000
