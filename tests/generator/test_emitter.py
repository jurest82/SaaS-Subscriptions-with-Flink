import random
from datetime import datetime, timedelta, timezone

import pytest
from fakes import FakePublisher

from generator.emitter import Emitter
from generator.engine import Engine
from generator.population import build_initial_customers

START = datetime(2026, 1, 15, 10, 0, tzinfo=timezone.utc)


def build():
    publisher = FakePublisher()
    return Emitter(Engine(random.Random(3)), publisher), publisher


def run(emitter, seconds, offset=0):
    for index in range(round(offset * 100), round((offset + seconds) * 100)):
        emitter.step(START + timedelta(seconds=index / 100), 0.01)


def test_the_emitter_starts_paused():
    emitter, publisher = build()
    run(emitter, 1)
    assert emitter.status()['state'] == 'paused'
    assert not publisher.events


def test_it_emits_1000_events_per_second_by_default():
    emitter, _ = build()
    emitter.start()
    run(emitter, 5)
    assert emitter.engine.emitted == pytest.approx(5000, abs=2)


def test_the_rate_changes_while_running():
    emitter, _ = build()
    emitter.start()
    emitter.set_rate(3000)
    run(emitter, 2)
    assert emitter.engine.emitted == pytest.approx(6000, abs=2)


@pytest.mark.parametrize('rate', [99, 3001, 0, -5, 1500.5, '1000', None, True])
def test_a_rate_out_of_range_is_rejected(rate):
    emitter, _ = build()
    with pytest.raises(ValueError):
        emitter.set_rate(rate)
    assert emitter.rate == 1000


@pytest.mark.parametrize('rate', [100, 3000])
def test_the_limits_of_the_rate_are_accepted(rate):
    emitter, _ = build()
    emitter.set_rate(rate)
    assert emitter.rate == rate


def test_pausing_delivers_the_pending_messages_and_stops():
    emitter, publisher = build()
    emitter.start()
    emitter.set_rate(3000)
    run(emitter, 3)
    pending = len(emitter.engine.pending)
    published = len(publisher.events)
    assert pending > 0

    emitter.pause()
    assert len(publisher.events) == published + pending
    assert emitter.engine.pending == []
    assert len({e['event_id']
                for e in publisher.events}) == emitter.engine.emitted

    run(emitter, 1, offset=3)
    assert len(publisher.events) == published + pending


def test_resuming_keeps_the_state_of_the_customers():
    emitter, _ = build()
    emitter.start()
    run(emitter, 2)
    emitter.pause()
    before = emitter.status()['active_customers']
    emitter.start()
    assert emitter.status()['active_customers'] == before


def test_reset_publishes_the_initial_customers_and_pauses():
    emitter, publisher = build()
    emitter.start()
    run(emitter, 1)
    emitter.reset()

    assert publisher.customers == build_initial_customers()
    assert publisher.flushes == 1
    status = emitter.status()
    assert status['state'] == 'paused'
    assert status['total_active_customers'] == 100000
    assert status['counters'] == {
        'emitted': 0,
        'late': 0,
        'duplicates': 0
    }


def test_the_scenarios_are_started_by_name():
    emitter, _ = build()
    emitter.start_scenario('churn-spike-mexico')
    assert emitter.status()['scenarios'][0]['name'] == 'churn-spike-mexico'
    with pytest.raises(ValueError):
        emitter.start_scenario('unknown')
