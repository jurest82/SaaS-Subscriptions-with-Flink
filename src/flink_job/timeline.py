from bisect import bisect_left
from dataclasses import dataclass, replace
from datetime import timedelta
from decimal import Decimal
from typing import Optional

ZERO = Decimal('0.00')
HISTORY = timedelta(minutes=2)
MOVEMENT_TYPES = {
    'purchase': 'new',
    'upgrade': 'expansion',
    'downgrade': 'contraction',
    'churn': 'churn'
}


@dataclass(frozen=True)
class Snapshot:
    plan_id: Optional[str] = None
    price_local: Optional[Decimal] = None
    mrr_usd: Decimal = ZERO


@dataclass
class Entry:
    event_id: str
    event_time: object
    event_type: str
    plan_id: Optional[str]
    country: str
    segment: str
    currency: str
    fx_rate: Decimal
    before: Snapshot
    after: Snapshot
    arrival: int

    @property
    def sort_key(self):
        return (self.event_time, self.arrival)

    @property
    def delta(self):
        return self.after.mrr_usd - self.before.mrr_usd


@dataclass(frozen=True)
class Emission:
    entry: Entry
    delta: Decimal
    is_correction: bool

    @property
    def movement_type(self):
        return MOVEMENT_TYPES[self.entry.event_type]


def snapshot_of(plan_id, quote):
    if plan_id is None:
        return Snapshot()
    return Snapshot(plan_id, quote.price_local, quote.price_usd)


class Timeline:
    """What Flink remembers of one customer.

    The base is the state of the subscription before the first remembered
    event. The entries are the recent events in the order in which they
    happened, each with the result that was emitted for it.
    """

    def __init__(self):
        self.base = Snapshot()
        self.entries = []
        self.newest = None
        self.arrivals = 0
        self.country = None
        self.initial = False

    def current(self):
        return self.entries[-1].after if self.entries else self.base

    def set_initial(self, plan_id, quote, country=None):
        self.base = snapshot_of(plan_id, quote)
        self.initial = True
        self.country = self.country or country
        return self._correct_follower(0, self.base)

    def add(self, event, quote):
        if any(e.event_id == event['event_id'] for e in self.entries):
            return [], True
        self.country = self.country or event['country']
        entry = Entry(event['event_id'], event['event_time'],
                      event['event_type'], event['plan_id'], event['country'],
                      event['segment'], quote.currency,
                      quote.fx_rate, Snapshot(),
                      snapshot_of(event['plan_id'], quote), self.arrivals)
        self.arrivals += 1
        index = bisect_left(self.entries,
                            entry.sort_key,
                            key=lambda e: e.sort_key)
        entry.before = self.entries[index - 1].after if index else self.base
        self.entries.insert(index, entry)
        emissions = [Emission(replace(entry), entry.delta, False)]
        emissions += self._correct_follower(index + 1, entry.after)
        self._forget_old(entry)
        return emissions, False

    def _correct_follower(self, index, after):
        if index >= len(self.entries):
            return []
        follower = self.entries[index]
        if follower.before == after:
            return []
        old_delta = follower.delta
        follower.before = after
        return [Emission(replace(follower), follower.delta - old_delta, True)]

    def _forget_old(self, added):
        if self.newest is None or added.event_time > self.newest:
            self.newest = added.event_time
        oldest_kept = self.newest - HISTORY
        while (self.entries and self.entries[0] is not added and
               self.entries[0].event_time < oldest_kept):
            self.base = self.entries.pop(0).after
