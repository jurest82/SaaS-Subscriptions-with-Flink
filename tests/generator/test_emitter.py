import random
from datetime import datetime, timedelta, timezone

import pytest
from fakes import FakePublisher

from generator.emitter import (GRACE_SECONDS, PAUSE_AFTER_SECONDS,
                               WARN_AFTER_SECONDS, Emitter)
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


class Clock:

    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


def build_with_clock():
    clock = Clock()
    emitter = Emitter(Engine(random.Random(3)), FakePublisher(), clock=clock)
    return emitter, clock


def test_the_limits_are_30_minutes_and_3_more_to_decide():
    assert WARN_AFTER_SECONDS == 30 * 60
    assert GRACE_SECONDS == 3 * 60
    assert PAUSE_AFTER_SECONDS == 33 * 60


def test_it_counts_the_time_it_runs_without_stopping():
    emitter, clock = build_with_clock()
    assert emitter.status()['run_seconds'] is None

    emitter.start()
    clock.advance(125)

    status = emitter.status()
    assert status['run_seconds'] == 125
    assert status['warn_after_seconds'] == WARN_AFTER_SECONDS
    assert status['pause_after_seconds'] == PAUSE_AFTER_SECONDS
    assert status['auto_paused'] is False


def test_it_keeps_running_during_the_warning_and_pauses_when_it_ends():
    emitter, clock = build_with_clock()
    emitter.start()

    clock.advance(PAUSE_AFTER_SECONDS - 1)
    run(emitter, 0.1)
    assert emitter.status()['state'] == 'running'

    clock.advance(1)
    run(emitter, 0.1, offset=1)
    status = emitter.status()
    assert status['state'] == 'paused'
    assert status['auto_paused'] is True
    assert status['run_seconds'] is None


def test_extending_starts_the_count_again():
    emitter, clock = build_with_clock()
    emitter.start()
    clock.advance(WARN_AFTER_SECONDS + 60)

    emitter.extend()
    clock.advance(PAUSE_AFTER_SECONDS - 1)
    run(emitter, 0.1)

    assert emitter.status()['state'] == 'running'
    assert emitter.status()['run_seconds'] == PAUSE_AFTER_SECONDS - 1


def test_extending_a_paused_generator_does_nothing():
    emitter, _ = build_with_clock()

    emitter.extend()

    status = emitter.status()
    assert status['state'] == 'paused'
    assert status['run_seconds'] is None


def test_starting_again_clears_the_automatic_pause_and_the_count():
    emitter, clock = build_with_clock()
    emitter.start()
    clock.advance(PAUSE_AFTER_SECONDS)
    run(emitter, 0.1)
    assert emitter.status()['auto_paused'] is True

    emitter.start()

    status = emitter.status()
    assert status['state'] == 'running'
    assert status['auto_paused'] is False
    assert status['run_seconds'] == 0


def test_starting_a_generator_that_runs_does_not_restart_the_count():
    emitter, clock = build_with_clock()
    emitter.start()
    clock.advance(500)

    emitter.start()

    assert emitter.status()['run_seconds'] == 500


def test_a_manual_pause_is_not_an_automatic_one_and_stops_the_count():
    emitter, clock = build_with_clock()
    emitter.start()
    clock.advance(100)

    emitter.pause()

    status = emitter.status()
    assert status['auto_paused'] is False
    assert status['run_seconds'] is None


def test_reset_clears_the_automatic_pause():
    emitter, clock = build_with_clock()
    emitter.start()
    clock.advance(PAUSE_AFTER_SECONDS)
    run(emitter, 0.1)
    assert emitter.status()['auto_paused'] is True

    emitter.reset()

    status = emitter.status()
    assert status['auto_paused'] is False
    assert status['run_seconds'] is None
