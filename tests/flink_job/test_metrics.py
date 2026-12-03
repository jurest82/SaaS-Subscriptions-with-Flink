import pickle
import random
from datetime import timedelta
from decimal import Decimal

from flink_helpers import (PLAN_USD, START, generator_arrivals, make_event,
                           new_book, quote_for)

from flink_job.metrics import (KEPT_WINDOWS, MOVEMENTS, WINDOW_MS, Metrics,
                               event_delta, initial_delta, track_event,
                               track_initial, window_start)
from flink_job.timeline import Timeline
from generator.engine import CANCELLED, COUNTRY_NAMES, Engine
from generator.population import PLANS, build_initial_customers

BOOK = new_book()
ZERO = Decimal('0')


class Bucket:
    """What the processor keeps for the customers of one bucket."""

    def __init__(self):
        self.metrics = Metrics()
        self.timelines = {}

    def timeline(self, customer_id):
        return self.timelines.setdefault(customer_id, Timeline())

    def initial(self, customer_id, plan_id, country):
        return track_initial(self.metrics, self.timeline(customer_id), plan_id,
                             country, BOOK.quote(plan_id, country))

    def event(self, event, customer_id='C000001'):
        return track_event(self.metrics, self.timeline(customer_id), event,
                           quote_for(BOOK, event))

    def rows(self):
        return {
            (m, d, w): v
            for m, d, w, v in self.metrics.rows()
        }


def row(rows, metric, dimension='total', window=None):
    return rows[(metric, dimension, window)]


def generator_run(seconds, rate):
    engine = Engine(random.Random(11))
    return engine, generator_arrivals(engine, seconds, rate)


def replay(initial, arrivals):
    bucket = Bucket()
    for customer_id, customer in initial.items():
        bucket.initial(customer_id, customer['plan_id'], customer['country'])
    for event in arrivals:
        bucket.event(event, event['customer_id'])
    return bucket


def final_state(engine, initial):
    state = {
        'country': dict.fromkeys(('MX', 'CO', 'DO'), ZERO),
        'plan': dict.fromkeys(PLAN_USD, ZERO),
        'active': dict.fromkeys(('MX', 'CO', 'DO'), 0),
        'initial_current': ZERO,
        'initial_inactive': 0
    }
    for number, plan in enumerate(engine.plan):
        country = COUNTRY_NAMES[engine.country[number]]
        active = plan != CANCELLED
        mrr = PLAN_USD[PLANS[plan]] if active else ZERO
        state['country'][country] += mrr
        state['active'][country] += active
        if active:
            state['plan'][PLANS[plan]] += mrr
        if f'C{number:06d}' in initial:
            state['initial_current'] += mrr
            state['initial_inactive'] += not active
    return state


def true_movements(arrivals, initial):
    types = {
        'purchase': 'new',
        'upgrade': 'expansion',
        'downgrade': 'contraction',
        'churn': 'churn'
    }
    totals = dict.fromkeys(MOVEMENTS, ZERO)
    windows = {}
    by_customer = {}
    for event in {
            e['event_id']: e
            for e in arrivals
    }.values():
        by_customer.setdefault(event['customer_id'], []).append(event)
    for customer_id, events in by_customer.items():
        previous = (PLAN_USD[initial[customer_id]['plan_id']]
                    if customer_id in initial else ZERO)
        for event in sorted(events, key=lambda e: e['event_time']):
            current = PLAN_USD[event['plan_id']] if event['plan_id'] else ZERO
            kind = types[event['event_type']]
            totals[kind] += current - previous
            window = windows.setdefault(window_start(event['event_time']),
                                        dict.fromkeys(MOVEMENTS, ZERO))
            window[kind] += current - previous
            previous = current
    return totals, windows


def test_the_state_metrics_match_the_final_state_of_the_generator():
    initial = {
        c['customer_id']: c
        for c in build_initial_customers()
    }
    engine, arrivals = generator_run(20, 3000)

    bucket = replay(initial, arrivals)

    expected = final_state(engine, initial)
    rows = bucket.rows()
    for country, value in expected['country'].items():
        assert row(rows, 'mrr_country', country) == value
        assert row(rows, 'active_customers',
                   country) == expected['active'][country]
    for plan, value in expected['plan'].items():
        assert row(rows, 'mrr_plan', plan) == value
    assert row(rows, 'mrr_total') == sum(expected['country'].values())
    assert row(rows, 'initial_customers') == 100000
    assert row(rows, 'events_received') == len(arrivals)
    assert row(rows, 'duplicates_discarded') == engine.duplicates
    assert row(
        rows,
        'customer_churn') == Decimal(expected['initial_inactive']) / 100000
    assert row(rows,
               'nrr') == expected['initial_current'] / row(rows, 'initial_mrr')
    assert row(rows, 'initial_mrr') == sum(PLAN_USD[c['plan_id']]
                                           for c in initial.values())


def test_the_movements_match_the_same_events_processed_in_order():
    initial = {
        c['customer_id']: c
        for c in build_initial_customers()
    }
    _, arrivals = generator_run(20, 3000)

    bucket = replay(initial, arrivals)

    totals, windows = true_movements(arrivals, initial)
    assert bucket.metrics.movement_totals == totals
    assert bucket.metrics.windows == windows


def test_nrr_churn_and_quick_ratio_with_a_small_case():
    bucket = Bucket()
    bucket.initial('C000001', 'pyme', 'MX')
    bucket.initial('C000002', 'pro', 'CO')
    rows = bucket.rows()
    assert row(rows, 'initial_mrr') == Decimal('75')
    assert row(rows, 'nrr') == Decimal('1')
    assert ('quick_ratio', 'total', None) not in rows

    bucket.event(make_event(1, 'purchase', 'pyme', 1), 'C000003')
    bucket.event(make_event(2, 'upgrade', 'pro', 2, country='MX'), 'C000001')
    bucket.event(make_event(3, 'churn', None, 3, country='CO'), 'C000002')
    rows = bucket.rows()

    assert row(rows, 'mrr_total') == Decimal('75')
    assert row(rows, 'active_customers') == 2
    assert row(rows, 'arpa') == Decimal('75') / 2
    assert row(rows, 'customer_churn') == Decimal('0.00001')
    assert row(rows, 'nrr') == Decimal('50') / Decimal('75')
    assert row(rows, 'quick_ratio') == Decimal('50') / Decimal('50')
    assert row(rows, 'mrr_plan', 'pro') == Decimal('50')
    assert row(rows, 'mrr_plan', 'pyme') == Decimal('25')


def test_the_ratios_have_no_row_when_their_denominator_is_zero():
    rows = Bucket().rows()
    for name in ('arpa', 'nrr', 'quick_ratio'):
        assert (name, 'total', None) not in rows
    assert row(rows, 'customer_churn') == ZERO


def test_a_late_event_goes_to_its_window_and_the_sums_stay_exact():
    bucket = Bucket()
    bucket.initial('C000001', 'emprendedor', 'MX')
    bucket.event(make_event(2, 'upgrade', 'pro', 25))
    late = make_event(1, 'upgrade', 'pyme', 5)
    bucket.event(late)

    first, second = window_start(
        late['event_time']), window_start(START + timedelta(seconds=25))
    windows = bucket.metrics.windows
    assert first != second
    assert windows[first]['expansion'] == Decimal('15')
    assert windows[second]['expansion'] == Decimal('25')
    assert bucket.metrics.movement_totals['expansion'] == Decimal('40')
    assert row(bucket.rows(), 'mrr_total') == Decimal('50')


def test_old_windows_are_dropped_and_the_totals_are_kept():
    bucket = Bucket()
    bucket.initial('C000001', 'emprendedor', 'MX')
    plan = 0
    for second in range(0, 400, 5):
        plan = 1 - plan
        kind = 'upgrade' if plan else 'downgrade'
        bucket.event(make_event(second, kind, PLANS[plan], second))
    starts = sorted(bucket.metrics.windows)
    assert len(starts) <= KEPT_WINDOWS + 1
    assert starts[-1] - starts[0] <= KEPT_WINDOWS * WINDOW_MS
    assert bucket.metrics.movement_totals['expansion'] > 400


def test_the_deltas_rebuild_the_same_metrics_somewhere_else():
    rng = random.Random(3)
    direct, rebuilt = Metrics(), Metrics()
    timelines = {}
    deltas = []
    for number in range(200):
        customer_id = f'C{number:06d}'
        timeline = timelines.setdefault(customer_id, Timeline())
        plan = rng.choice(PLANS)
        country = rng.choice(('MX', 'CO', 'DO'))
        _, delta = initial_delta(timeline, plan, country,
                                 BOOK.quote(plan, country))
        direct.apply(delta)
        deltas.append(pickle.dumps(delta))
    for number in range(300):
        customer_id = f'C{rng.randrange(200):06d}'
        timeline = timelines[customer_id]
        event = make_event(number,
                           rng.choice(('churn', 'upgrade')),
                           None,
                           number % 60,
                           country=timeline.country)
        event['plan_id'] = None if event['event_type'] == 'churn' else 'plus'
        event['event_id'] = f'x{number}'
        _, delta = event_delta(timeline, event, quote_for(BOOK, event))
        direct.apply(delta)
        deltas.append(pickle.dumps(delta))

    for delta in deltas:
        rebuilt.apply(pickle.loads(delta))

    assert sorted(rebuilt.rows(), key=str) == sorted(direct.rows(), key=str)
    assert direct.events_received == 300


def test_the_rows_have_the_expected_names_and_six_windows_of_four_types():
    bucket = Bucket()
    bucket.initial('C000001', 'pyme', 'MX')
    bucket.event(make_event(1, 'upgrade', 'pro', 1))
    names = {(m, d)
             for m, d, _, _ in bucket.metrics.rows()}
    assert {('mrr_total', 'total'), ('mrr_country', 'DO'), ('mrr_plan', 'plus'),
            ('active_customers', 'CO'), ('events_received', 'total'),
            ('initial_mrr', 'total')} <= names
    movements = [(d, w)
                 for m, d, w, _ in bucket.metrics.rows()
                 if m == 'movement']
    assert len(movements) == 24
    assert {d
            for d, _ in movements} == set(MOVEMENTS)
    assert len({w
                for _, w in movements}) == 6


def test_the_output_counters_and_the_newest_event_time_follow_the_emissions():
    bucket = Bucket()
    bucket.initial('C000001', 'emprendedor', 'MX')
    emissions = []
    emissions += bucket.event(make_event(2, 'upgrade', 'pro', 20))
    emissions += bucket.event(make_event(1, 'upgrade', 'pyme', 10))
    emissions += bucket.event(make_event(3, 'upgrade', 'pro', 20))
    rows = bucket.rows()

    assert row(rows, 'enriched_emitted') == len(emissions) == 4
    assert row(rows, 'movements_emitted') == 4
    newest = (START + timedelta(seconds=20)).timestamp()
    assert row(rows, 'newest_event_time') == Decimal(str(newest))


def test_a_duplicate_adds_no_output_and_does_not_move_the_newest_event_time():
    bucket = Bucket()
    bucket.initial('C000001', 'pyme', 'MX')
    event = make_event(1, 'upgrade', 'pro', 5)
    bucket.event(event)
    before = bucket.rows()

    bucket.event(event)
    after = bucket.rows()

    assert row(after, 'enriched_emitted') == row(before, 'enriched_emitted')
    assert row(after, 'events_received') == 2
    assert row(after, 'newest_event_time') == row(before, 'newest_event_time')
