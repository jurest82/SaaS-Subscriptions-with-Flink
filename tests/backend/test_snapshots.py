from datetime import datetime, timedelta, timezone
from decimal import Decimal

from backend.snapshots import (HISTORY_SIZE, Assembler, History, lag_seconds,
                               metrics_view, pipeline_view)

AT = datetime(2026, 1, 15, 10, 0, 0, tzinfo=timezone.utc)
WINDOW = datetime(2026, 1, 15, 9, 59, 50, tzinfo=timezone.utc)


def row(metric, dimension, value, emitted_at=AT, window=None):
    return {
        'metric': metric,
        'dimension': dimension,
        'window_start': window,
        'value': Decimal(str(value)),
        'emitted_at': emitted_at
    }


def snapshot(rows, emitted_at=AT):
    return {
        'emitted_at': emitted_at,
        'rows': {
            (m, d, w): Decimal(str(v))
            for m, d, w, v in rows
        }
    }


def counters(received, enriched, movements, emitted_at=AT, newest=None):
    rows = [('events_received', 'total', None, received),
            ('enriched_emitted', 'total', None, enriched),
            ('movements_emitted', 'total', None, movements)]
    if newest is not None:
        rows.append(('newest_event_time', 'total', None, newest))
    return snapshot(rows, emitted_at)


def test_a_snapshot_is_delivered_only_when_it_ends():
    assembler = Assembler()
    assert assembler.feed(row('mrr_total', 'total', 100)) is None
    assert assembler.feed(row('mrr_country', 'MX', 40)) is None
    done = assembler.feed(row('snapshot_end', 'total', 0))

    assert done['emitted_at'] == AT
    assert done['rows'][('mrr_total', 'total', None)] == 100
    assert done['rows'][('mrr_country', 'MX', None)] == 40


def test_the_ticks_do_not_mix_and_an_older_unfinished_one_is_dropped():
    assembler = Assembler()
    later = AT + timedelta(seconds=1)
    assembler.feed(row('mrr_total', 'total', 1, emitted_at=AT))
    assembler.feed(row('mrr_total', 'total', 2, emitted_at=later))
    done = assembler.feed(row('snapshot_end', 'total', 0, emitted_at=later))

    assert done['rows'] == {
        ('mrr_total', 'total', None): 2
    }
    assert not assembler.pending


def test_the_metrics_view_has_every_metric_and_the_windows_in_order():
    first = WINDOW
    second = WINDOW + timedelta(seconds=10)
    view = metrics_view(
        snapshot([
            ('mrr_total', 'total', None, '4625000.000000'),
            ('mrr_country', 'MX', None, 2081250),
            ('mrr_plan', 'pro', None, 1250000),
            ('active_customers', 'total', None, 100000),
            ('active_customers', 'CO', None, 35000),
            ('arpa', 'total', None, '46.25'),
            ('nrr', 'total', None, 1),
            ('customer_churn', 'total', None, '0.00001'),
            ('movement', 'new', second, 50),
            ('movement', 'churn', first, -25),
            ('initial_customers', 'total', None, 100000),
            ('initial_mrr', 'total', None, 4625000),
        ]))

    assert view['mrr_total'] == 4625000.0
    assert view['mrr_country']['MX'] == 2081250.0
    assert view['mrr_plan']['pro'] == 1250000.0
    assert view['active_customers']['total'] == 100000
    assert view['active_customers']['CO'] == 35000
    assert (view['arpa'], view['nrr'], view['customer_churn']) == (46.25, 1.0,
                                                                   0.00001)
    assert view['quick_ratio'] is None
    assert [m['window_start'] for m in view['movements']
            ] == [first.isoformat(), second.isoformat()]
    assert view['movements'][0]['churn'] == -25.0
    assert view['movements'][1]['new'] == 50.0
    assert view['movements'][1]['expansion'] == 0.0
    assert view['initial_customers'] == 100000


def test_the_rates_are_the_difference_of_the_counters_over_the_time():
    previous = counters(1000, 1100, 1050)
    current = counters(4000, 4300, 4150, emitted_at=AT + timedelta(seconds=2))

    rates = pipeline_view(previous, current, AT.timestamp())

    assert rates['events_per_second'] == {
        'membership_events': 1500.0,
        'membership_events_enriched': 1600.0,
        'mrr_movements': 1550.0
    }


def test_a_zero_interval_and_a_reset_counter_give_a_zero_rate():
    same = counters(10, 10, 10)
    assert pipeline_view(same, same, 0)['events_per_second'] == {
        'membership_events': 0.0,
        'membership_events_enriched': 0.0,
        'mrr_movements': 0.0
    }
    after_reset = counters(5, 5, 5, emitted_at=AT + timedelta(seconds=1))
    before_reset = counters(5000, 5000, 5000)
    assert pipeline_view(before_reset, after_reset,
                         0)['events_per_second']['membership_events'] == 0.0
    assert pipeline_view(None, same,
                         0)['events_per_second']['membership_events'] == 0.0


def test_the_latency_is_the_age_of_the_newest_event_when_it_arrives():
    current = counters(10, 10, 10, newest=AT.timestamp() - 1.5)
    assert pipeline_view(None, current,
                         AT.timestamp())['latency_seconds'] == 1.5
    assert pipeline_view(None, counters(1, 1, 1),
                         AT.timestamp())['latency_seconds'] is None
    future = counters(10, 10, 10, newest=AT.timestamp() + 5)
    assert pipeline_view(None, future, AT.timestamp())['latency_seconds'] == 0.0


def test_the_lag_in_seconds_divides_by_the_rate():
    assert lag_seconds(3000, 1500.0) == 2.0
    assert lag_seconds(0, 0.0) == 0.0
    assert lag_seconds(500, 0.0) is None
    assert lag_seconds(None, 1000.0) is None


def test_the_history_keeps_only_the_latest_snapshots():
    history = History()
    for number in range(HISTORY_SIZE + 25):
        history.append(number)
    assert len(history) == HISTORY_SIZE
    assert history[0] == 25
    assert history[-1] == HISTORY_SIZE + 24
