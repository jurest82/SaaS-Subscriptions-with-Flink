import heapq
import itertools
import random
import uuid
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
CHANGES = {
    'upgrade': (PLANS[:-1], 1),
    'downgrade': (PLANS[1:], -1)
}


class Customer:
    __slots__ = ('country', 'plan', 'segment', 'index')

    def __init__(self, country, plan, segment, index):
        self.country = country
        self.plan = plan
        self.segment = segment
        self.index = index


class Scenario:

    def __init__(self, country, event_type, ends_at):
        self.country = country
        self.event_type = event_type
        self.ends_at = ends_at
        self.limited = False


class Engine:

    def __init__(self, rng=None):
        self.rng = rng or random.Random()
        self.countries = list(COUNTRIES)
        self.country_weights = list(COUNTRIES.values())
        self.dispatch = {
            'purchase': self._purchase,
            'upgrade': self._upgrade,
            'downgrade': self._downgrade,
            'churn': self._churn
        }
        self.reset()

    def reset(self):
        self.initial_customers = build_initial_customers()
        self.pools = {
            country: {
                plan: []
                for plan in PLANS
            }
            for country in COUNTRIES
        }
        self.customers = {}
        for customer in self.initial_customers:
            self._add(customer['customer_id'], customer['country'],
                      customer['plan_id'], customer['segment'])
        self.next_id = len(self.initial_customers)
        self.scenarios = {}
        self.pending = []
        self.sequence = itertools.count()
        self.emitted = 0
        self.late = 0
        self.duplicates = 0

    def generate(self, now):
        country = self.rng.choices(self.countries, self.country_weights)[0]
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
        self.scenarios[name] = Scenario(country, event_type, ends_at)

    def status(self, now):
        active = {
            country: sum(len(pool) for pool in plans.values())
            for country, plans in self.pools.items()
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

    def _add(self, customer_id, country, plan, segment):
        pool = self.pools[country][plan]
        self.customers[customer_id] = Customer(country, plan, segment,
                                               len(pool))
        pool.append(customer_id)

    def _remove(self, customer_id):
        customer = self.customers[customer_id]
        pool = self.pools[customer.country][customer.plan]
        last = pool.pop()
        if last != customer_id:
            pool[customer.index] = last
            self.customers[last].index = customer.index
        return customer

    def _plans_for(self, event_type):
        if event_type == 'purchase':
            return None
        if event_type == 'churn':
            return PLANS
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
        customer_id = pool[self.rng.randrange(len(pool))]
        return customer_id, self.customers[customer_id]

    def _event(self, now, customer_id, customer, event_type, plan_id):
        return {
            'event_id':
                str(uuid.UUID(int=self.rng.getrandbits(128), version=4)),
            'event_time':
                now,
            'customer_id':
                customer_id,
            'country':
                customer.country,
            'segment':
                customer.segment,
            'event_type':
                event_type,
            'plan_id':
                plan_id
        }

    def _purchase(self, country, now):
        customer_id = f'C{self.next_id:06d}'
        self.next_id += 1
        plan = self.rng.choice(PLANS)
        segment = 'pyme' if self.rng.random() < PYME_SHARE else 'contador'
        self._add(customer_id, country, plan, segment)
        return self._event(now, customer_id, self.customers[customer_id],
                           'purchase', plan)

    def _change(self, country, now, event_type):
        plans, step = CHANGES[event_type]
        customer_id, customer = self._draw(country, plans)
        plan = PLANS[PLANS.index(customer.plan) + step]
        self._remove(customer_id)
        self._add(customer_id, country, plan, customer.segment)
        return self._event(now, customer_id, self.customers[customer_id],
                           event_type, plan)

    def _upgrade(self, country, now):
        return self._change(country, now, 'upgrade')

    def _downgrade(self, country, now):
        return self._change(country, now, 'downgrade')

    def _churn(self, country, now):
        customer_id, customer = self._draw(country, PLANS)
        self._remove(customer_id)
        del self.customers[customer_id]
        return self._event(now, customer_id, customer, 'churn', None)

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
