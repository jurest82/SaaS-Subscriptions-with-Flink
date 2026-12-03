from datetime import datetime, timezone
from decimal import Decimal

from backend.live import Live

AT = datetime(2026, 1, 15, 10, 0, 0, tzinfo=timezone.utc)


def snapshot(initial_customers):
    return {
        'emitted_at': AT,
        'rows': {
            ('mrr_total', 'total', None): Decimal(4625000),
            ('initial_customers', 'total', None): Decimal(initial_customers)
        }
    }


def build():
    live = Live(lambda: {
        'running': False
    })
    live.update(flink={
        'state': 'RUNNING',
        'lag_events': 0
    })
    return live


def test_it_is_not_ready_without_a_fresh_snapshot_of_a_loaded_base():
    live = build()
    assert not live.ready()

    live.on_snapshot(snapshot(60000), live.generation)
    assert not live.ready()

    live.on_snapshot(snapshot(100000), live.generation)
    assert live.ready()


def test_it_is_not_ready_while_the_job_is_not_running():
    live = build()
    live.on_snapshot(snapshot(100000), live.generation)
    live.update(flink={
        'state': 'RESTARTING',
        'lag_events': 0
    })
    assert not live.ready()


def test_clearing_forgets_the_snapshot_of_the_old_job():
    live = build()
    live.on_snapshot(snapshot(100000), live.generation)
    assert live.ready()

    live.clear()

    assert not live.ready()
    assert live.state()['metrics'] is None
    assert live.state()['age_seconds'] is None


def test_a_snapshot_that_was_read_before_clearing_is_ignored():
    live = build()
    old_generation = live.generation
    live.clear()

    live.on_snapshot(snapshot(100000), old_generation)

    assert not live.ready()
    assert live.latest is None

    live.on_snapshot(snapshot(100000), live.generation)
    assert live.ready()


def test_the_history_keeps_one_point_per_second_and_is_cleared():
    live = build()
    live.on_snapshot(snapshot(100000), live.generation)
    live.on_snapshot(snapshot(100000), live.generation)
    assert len(live.history) == 1

    live.clear()
    assert len(live.history) == 0


def test_the_history_skips_the_snapshots_of_the_initial_load():
    live = build()

    live.on_snapshot(snapshot(0), live.generation)
    live.on_snapshot(snapshot(60000), live.generation)
    assert len(live.history) == 0

    live.on_snapshot(snapshot(100000), live.generation)
    assert len(live.history) == 1
    assert live.history[0]['mrr_total'] == 4625000.0
