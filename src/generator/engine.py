import heapq
import itertools
import random
import uuid
from array import array
from datetime import timedelta

from generator.population import (COUNTRIES, PLANS, PYME_SHARE,
                                  build_initial_customers)

MIX = {
    'purchase': 30,
    'upgrade': 30,
    'downgrade': 25,
    'churn': 15
}
LATE_PROBABILITY = 0.03
DUPLICATE_PROBABILITY = 0.01
MAX_DELAY_SECONDS = 30
SCENARIOS = {
    'churn-spike-mexico': ('MX', 'churn'),
    'upgrade-campaign-colombia': ('CO', 'upgrade')
}
SCENARIO_SHARE = 0.8
SCENARIO_SECONDS = 60

COUNTRY_NAMES = list(COUNTRIES)
SEGMENT_NAMES = ['pyme', 'contador']
CANCELLED = 255
ALL_PLANS = list(range(len(PLANS)))
CHANGES = {
    'upgrade': (ALL_PLANS[:-1], 1),
    'downgrade': (ALL_PLANS[1:], -1)
}


class Scenario:

    def __init__(self, country, event_type, ends_at):
        self.country = country
        self.event_type = event_type
        self.ends_at = ends_at
        self.limited = False


class Engine:
    """Customers are numbers: C000123 is the customer 123.

    The country, the segment, the plan and the position in its pool of every
    customer are kept in compact arrays indexed by that number, and the pools
    hold the numbers of the active customers of each country and plan.
    """

    def __init__(self, rng=None):
        self.rng = rng or random.Random()
        self.country_weights = list(COUNTRIES.values())
        self.dispatch = {
            'purchase': self._purchase,
            'upgrade': self._upgrade,
            'downgrade': self._downgrade,
            'churn': self._churn
        }
        self.reset()

    def reset(self):
        self.pools = [[array('I') for _ in PLANS] for _ in COUNTRY_NAMES]
        self.country = bytearray()
        self.segment = bytearray()
        self.plan = bytearray()
        self.slot = array('I')
        for customer in build_initial_customers():
            self._create(COUNTRY_NAMES.index(customer['country']),
                         SEGMENT_NAMES.index(customer['segment']),
                         PLANS.index(customer['plan_id']))
        self.scenarios = {}
        self.pending = []
        self.sequence = itertools.count()
        self.emitted = 0
        self.late = 0
        self.duplicates = 0

    def initial_customers(self):
        return build_initial_customers()

    def generate(self, now):
        country = self.rng.choices(range(len(COUNTRY_NAMES)),
                                   self.country_weights)[0]
        weights = self._weights(country, now)
        event_type = self.rng.choices(list(weights), list(weights.values()))[0]
        event = self.dispatch[event_type](country, now)
        self.emitted += 1
        self._schedule(event, now)
        return event

    def due(self, now):
        while self.pending and self.pending[0][0] <= now:
            yield heapq.heappop(self.pending)[2]

    def drain(self):
        messages = sorted(self.pending)
        self.pending = []
        return [(deliver_at, event, kind)
                for deliver_at, _, event, kind in messages]

    def start_scenario(self, name, now):
        if name not in SCENARIOS:
            raise ValueError(f'unknown scenario: {name}')
        country, event_type = SCENARIOS[name]
        ends_at = now + timedelta(seconds=SCENARIO_SECONDS)
        self.scenarios[name] = Scenario(COUNTRY_NAMES.index(country),
                                        event_type, ends_at)

    def status(self, now):
        active = {
            COUNTRY_NAMES[country]: sum(len(pool) for pool in pools)
            for country, pools in enumerate(self.pools)
        }
        scenarios = [{
            'name':
                name,
            'seconds_left':
                round((scenario.ends_at - now).total_seconds(), 1),
            'limited':
                scenario.limited
                or not self._possible(scenario.country, scenario.event_type)
        }
                     for name, scenario in self.scenarios.items()
                     if scenario.ends_at > now]
        return {
            'active_customers': active,
            'scenarios': scenarios,
            'counters': {
                'emitted': self.emitted,
                'late': self.late,
                'duplicates': self.duplicates
            }
        }

    def _create(self, country, segment, plan):
        number = len(self.plan)
        self.country.append(country)
        self.segment.append(segment)
        self.plan.append(plan)
        self.slot.append(0)
        self._enter(number, plan)
        return number

    def _enter(self, number, plan):
        pool = self.pools[self.country[number]][plan]
        self.slot[number] = len(pool)
        pool.append(number)
        self.plan[number] = plan

    def _leave(self, number):
        pool = self.pools[self.country[number]][self.plan[number]]
        last = pool.pop()
        if last != number:
            pool[self.slot[number]] = last
            self.slot[last] = self.slot[number]

    def _plans_for(self, event_type):
        if event_type == 'purchase':
            return None
        if event_type == 'churn':
            return ALL_PLANS
        return CHANGES[event_type][0]

    def _possible(self, country, event_type):
        plans = self._plans_for(event_type)
        if plans is None:
            return True
        return any(self.pools[country][plan] for plan in plans)

    def _scenario_for(self, country, now):
        for name, scenario in list(self.scenarios.items()):
            if scenario.ends_at <= now:
                del self.scenarios[name]
            elif scenario.country == country:
                return scenario
        return None

    def _weights(self, country, now):
        weights = dict(MIX)
        scenario = self._scenario_for(country, now)
        if scenario is not None:
            others = sum(weight for kind, weight in MIX.items()
                         if kind != scenario.event_type)
            weights = {
                kind:
                    SCENARIO_SHARE if kind == scenario.event_type else
                    (1 - SCENARIO_SHARE) * weight / others
                for kind, weight in MIX.items()
            }
            if not self._possible(country, scenario.event_type):
                scenario.limited = True
        return {
            kind: weight
            for kind, weight in weights.items()
            if self._possible(country, kind)
        }

    def _draw(self, country, plans):
        pools = [self.pools[country][plan] for plan in plans]
        pool = self.rng.choices(pools, [len(pool) for pool in pools])[0]
        return pool[self.rng.randrange(len(pool))]

    def _event(self, now, number, event_type, plan):
        return {
            'event_id':
                str(uuid.UUID(int=self.rng.getrandbits(128), version=4)),
            'event_time':
                now,
            'customer_id':
                f'C{number:06d}',
            'country':
                COUNTRY_NAMES[self.country[number]],
            'segment':
                SEGMENT_NAMES[self.segment[number]],
            'event_type':
                event_type,
            'plan_id':
                None if plan is None else PLANS[plan]
        }

    def _purchase(self, country, now):
        segment = 0 if self.rng.random() < PYME_SHARE else 1
        plan = self.rng.randrange(len(PLANS))
        number = self._create(country, segment, plan)
        return self._event(now, number, 'purchase', plan)

    def _change(self, country, now, event_type):
        plans, step = CHANGES[event_type]
        number = self._draw(country, plans)
        plan = self.plan[number] + step
        self._leave(number)
        self._enter(number, plan)
        return self._event(now, number, event_type, plan)

    def _upgrade(self, country, now):
        return self._change(country, now, 'upgrade')

    def _downgrade(self, country, now):
        return self._change(country, now, 'downgrade')

    def _churn(self, country, now):
        number = self._draw(country, ALL_PLANS)
        self._leave(number)
        self.plan[number] = CANCELLED
        return self._event(now, number, 'churn', None)

    def _push(self, deliver_at, event, kind):
        heapq.heappush(self.pending,
                       (deliver_at, next(self.sequence), event, kind))

    def _schedule(self, event, now):
        if self.rng.random() < LATE_PROBABILITY:
            self.late += 1
            delay = self.rng.uniform(1, MAX_DELAY_SECONDS)
            self._push(now + timedelta(seconds=delay), event, 'late')
        else:
            self._push(now, event, 'on_time')
        if self.rng.random() < DUPLICATE_PROBABILITY:
            self.duplicates += 1
            delay = self.rng.uniform(0, MAX_DELAY_SECONDS)
            self._push(now + timedelta(seconds=delay), event, 'duplicate')
