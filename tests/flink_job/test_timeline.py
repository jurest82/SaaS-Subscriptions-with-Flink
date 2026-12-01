import random
from datetime import timedelta
from decimal import Decimal

from flink_helpers import (PLAN_USD, START, make_event, new_book, quote_for)

from flink_job.timeline import Timeline
from generator.engine import CANCELLED, Engine
from generator.population import PLANS, build_initial_customers

BOOK = new_book()


def initial_timeline(plan_id, country='MX'):
    timeline = Timeline()
    timeline.set_initial(plan_id, BOOK.quote(plan_id, country))
    return timeline


def add(timeline, event):
    return timeline.add(event, quote_for(BOOK, event))


def total(emissions):
    return sum(e.delta for e in emissions)


def test_events_in_order_follow_the_plan_the_customer_has():
    timeline = initial_timeline('pyme')

    emissions, duplicate = add(timeline, make_event(1, 'upgrade', 'pro', 1))
    entry = emissions[0].entry
    assert not duplicate
    assert (entry.before.plan_id, entry.before.price_local,
            entry.before.mrr_usd) == ('pyme', Decimal('500'), Decimal('25.00'))
    assert (entry.after.plan_id, entry.after.price_local,
            entry.after.mrr_usd) == ('pro', Decimal('1000'), Decimal('50.00'))
    assert (emissions[0].movement_type, emissions[0].delta,
            emissions[0].is_correction) == ('expansion', Decimal('25.00'),
                                            False)

    emissions, _ = add(timeline, make_event(2, 'downgrade', 'emprendedor', 2))
    assert emissions[0].entry.before.plan_id == 'pro'
    assert (emissions[0].movement_type,
            emissions[0].delta) == ('contraction', Decimal('-40.00'))

    emissions, _ = add(timeline, make_event(3, 'churn', None, 3))
    assert emissions[0].entry.after.plan_id is None
    assert emissions[0].entry.after.price_local is None
    assert (emissions[0].movement_type,
            emissions[0].delta) == ('churn', Decimal('-10.00'))


def test_a_purchase_starts_from_nothing():
    emissions, _ = add(Timeline(), make_event(1, 'purchase', 'pyme', 1))
    entry = emissions[0].entry
    assert (entry.before.plan_id, entry.before.mrr_usd) == (None,
                                                            Decimal('0.00'))
    assert (emissions[0].movement_type,
            emissions[0].delta) == ('new', Decimal('25.00'))


def test_the_price_of_each_event_is_the_one_in_force_at_its_time():
    book = new_book()
    book.update([('pyme', 'MX', 'MXN', Decimal('600'), START, Decimal('0.05'))])

    before_the_change = make_event(1, 'purchase', 'pyme', -5)
    after_the_change = make_event(2, 'purchase', 'pyme', 5)
    old = Timeline().add(before_the_change, quote_for(book, before_the_change))
    new = Timeline().add(after_the_change, quote_for(book, after_the_change))

    assert old[0][0].entry.after.price_local == 500
    assert old[0][0].entry.after.mrr_usd == Decimal('25.00')
    assert new[0][0].entry.after.price_local == 600
    assert new[0][0].entry.after.mrr_usd == Decimal('30.00')


def test_a_repeated_event_id_is_discarded_and_changes_nothing():
    timeline = initial_timeline('pyme')
    event = make_event(1, 'upgrade', 'pro', 1)
    add(timeline, event)

    emissions, duplicate = add(timeline, event)
    assert (emissions, duplicate) == ([], True)
    assert len(timeline.entries) == 1

    emissions, _ = add(timeline, make_event(2, 'upgrade', 'plus', 2))
    assert emissions[0].entry.before.plan_id == 'pro'


def test_a_late_event_is_put_in_order_and_the_next_one_is_corrected():
    timeline = initial_timeline('emprendedor')
    upgrade_to_pro = make_event(2, 'upgrade', 'pro', 20)
    upgrade_to_pyme = make_event(1, 'upgrade', 'pyme', 10)

    first, _ = add(timeline, upgrade_to_pro)
    assert first[0].delta == Decimal('40.00')

    second, _ = add(timeline, upgrade_to_pyme)
    late, correction = second
    assert (late.movement_type, late.delta,
            late.is_correction) == ('expansion', Decimal('15.00'), False)
    assert late.entry.before.plan_id == 'emprendedor'
    assert (correction.entry.event_id, correction.movement_type,
            correction.is_correction) == ('E000002', 'expansion', True)
    assert correction.delta == Decimal('-15.00')
    assert correction.entry.before.plan_id == 'pyme'
    assert total(first + second) == Decimal('40.00')


def test_an_event_of_an_unknown_customer_is_corrected_when_it_becomes_known():
    timeline = Timeline()
    upgrade = make_event(2, 'upgrade', 'pro', 10)
    first, _ = add(timeline, upgrade)
    assert first[0].entry.before.plan_id is None
    assert first[0].delta == Decimal('50.00')

    corrections = timeline.set_initial('pyme', BOOK.quote('pyme', 'MX'))
    assert len(corrections) == 1
    assert (corrections[0].entry.event_id, corrections[0].movement_type,
            corrections[0].is_correction) == ('E000002', 'expansion', True)
    assert corrections[0].delta == Decimal('-25.00')
    assert corrections[0].entry.before.plan_id == 'pyme'


def test_a_late_purchase_corrects_the_events_that_arrived_before_it():
    timeline = Timeline()
    emissions = []
    emissions += add(timeline, make_event(2, 'upgrade', 'pro', 10))[0]
    emissions += add(timeline, make_event(3, 'churn', None, 20))[0]
    emissions += add(timeline, make_event(1, 'purchase', 'pyme', 5))[0]

    assert total(emissions) == Decimal('0.00')
    corrections = [e for e in emissions if e.is_correction]
    assert [(c.entry.event_id, c.movement_type, c.delta) for c in corrections
            ] == [('E000002', 'expansion', Decimal('-25.00'))]


def test_a_late_event_that_leaves_the_next_one_unchanged_emits_no_correction():
    timeline = initial_timeline('pyme')
    add(timeline, make_event(2, 'upgrade', 'pro', 20))

    emissions, _ = add(timeline, make_event(1, 'downgrade', 'pyme', 10))

    assert [e.is_correction for e in emissions] == [False]
    assert emissions[0].delta == Decimal('0.00')
    assert emissions[0].entry.before.plan_id == 'pyme'


def test_the_history_is_pruned_and_the_chain_stays_exact():
    timeline = initial_timeline('emprendedor')
    emissions = []
    plan_index = 0
    for second in range(1, 301):
        plan_index = 1 if plan_index == 0 else 0
        kind = 'upgrade' if plan_index == 1 else 'downgrade'
        event = make_event(second, kind, PLANS[plan_index], second)
        emissions += add(timeline, event)[0]
    assert len(timeline.entries) <= 121
    assert timeline.base.plan_id is not None
    assert total(emissions) == Decimal('0.00')

    late = make_event(1000, 'upgrade', 'pro', 295)
    emissions += add(timeline, late)[0]
    assert timeline.entries[-1].after.plan_id == 'emprendedor'
    assert total(emissions) == Decimal('0.00')


def random_customer(rng, count):
    index = rng.randrange(1, 3)
    initial = PLANS[index]
    events = []
    seconds = 0
    for number in range(1, count + 1):
        seconds += rng.uniform(0.5, 4)
        if number == count:
            kind = 'churn'
        else:
            kind = rng.choice(['upgrade'] * (index < 3) + ['downgrade'] *
                              (index > 0))
        index += {
            'upgrade': 1,
            'downgrade': -1
        }.get(kind, 0)
        events.append(
            make_event(number, kind, None if kind == 'churn' else PLANS[index],
                       seconds))
    return initial, events


def deliver(rng, events):
    arrivals = []
    for event in events:
        delay = rng.uniform(0, 30) if rng.random() < 0.3 else 0
        arrivals.append((event['event_time'] + timedelta(seconds=delay), event))
        if rng.random() < 0.2:
            repeat = rng.uniform(0, 30)
            arrivals.append(
                (event['event_time'] + timedelta(seconds=repeat), event))
    return [event for _, event in sorted(arrivals, key=lambda a: a[0])]


def test_any_arrival_order_gives_exact_movements():
    corrected = 0
    for seed in range(300):
        rng = random.Random(seed)
        initial, events = random_customer(rng, rng.randrange(2, 12))
        arrivals = deliver(rng, events)
        timeline = initial_timeline(initial)
        emitted = []
        discarded = 0
        for event in arrivals:
            emissions, duplicate = add(timeline, event)
            emitted += emissions
            discarded += duplicate

        assert total(emitted) == 0 - PLAN_USD[initial], f'seed {seed}'
        once = [e.entry.event_id for e in emitted if not e.is_correction]
        assert sorted(once) == sorted(e['event_id'] for e in events)
        assert discarded == len(arrivals) - len(events)
        corrected += any(e.is_correction for e in emitted)
    assert corrected > 30


def final_mrr(engine, number):
    plan = engine.plan[number]
    return Decimal('0.00') if plan == CANCELLED else PLAN_USD[PLANS[plan]]


def generator_arrivals(engine, seconds, rate):
    arrivals = []
    for index in range(seconds * rate):
        now = START + timedelta(seconds=index / rate)
        engine.generate(now)
        arrivals += list(engine.due(now))
    arrivals += [event for _, event, _ in engine.drain()]
    return arrivals


def replay(arrivals, initial):
    timelines = {}
    emitted = {}
    discarded = 0
    for event in arrivals:
        customer_id = event['customer_id']
        if customer_id not in timelines:
            timeline = Timeline()
            if customer_id in initial:
                plan_id = initial[customer_id]['plan_id']
                timeline.set_initial(plan_id,
                                     BOOK.quote(plan_id, event['country']))
            timelines[customer_id] = timeline
            emitted[customer_id] = []
        emissions, duplicate = add(timelines[customer_id], event)
        emitted[customer_id] += emissions
        discarded += duplicate
    return emitted, discarded


def test_the_events_of_the_generator_give_exact_movements_for_every_customer():
    engine = Engine(random.Random(7))
    initial = {
        c['customer_id']: c
        for c in build_initial_customers()
    }
    arrivals = generator_arrivals(engine, 40, 3000)

    emitted, discarded = replay(arrivals, initial)

    assert discarded == engine.duplicates
    assert len(arrivals) - discarded == engine.emitted
    corrected = 0
    for customer_id, emissions in emitted.items():
        start = (PLAN_USD[initial[customer_id]['plan_id']]
                 if customer_id in initial else Decimal('0.00'))
        assert start + total(emissions) == final_mrr(engine,
                                                     int(customer_id[1:]))
        corrected += any(e.is_correction for e in emissions)
    assert corrected > 0


def test_the_base_keeps_the_state_left_by_the_events_that_were_forgotten():
    timeline = initial_timeline('pyme')
    add(timeline, make_event(1, 'upgrade', 'pro', 1))
    add(timeline, make_event(2, 'churn', None, 200))
    assert [e.event_id for e in timeline.entries] == ['E000002']

    emissions, _ = add(timeline, make_event(3, 'downgrade', 'pyme', 150))

    assert emissions[0].entry.before.plan_id == 'pro'
    assert emissions[0].delta == Decimal('-25.00')
    assert emissions[1].entry.event_id == 'E000002'
    assert emissions[1].entry.before.plan_id == 'pyme'


def test_events_of_the_same_millisecond_keep_their_arrival_order():
    timeline = initial_timeline('pyme')
    first, _ = add(timeline, make_event(9, 'upgrade', 'pro', 5))
    second, _ = add(timeline, make_event(1, 'downgrade', 'pyme', 5))

    assert [e.is_correction for e in first + second] == [False, False]
    assert second[0].entry.before.plan_id == 'pro'
    assert second[0].delta == Decimal('-25.00')
