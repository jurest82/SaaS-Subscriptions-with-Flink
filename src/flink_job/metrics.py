from collections import namedtuple
from datetime import datetime, timedelta, timezone
from decimal import Decimal

ZERO = Decimal('0')
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
WINDOW_MS = 10000
KEPT_WINDOWS = 12
SNAPSHOT_WINDOWS = 6
INITIAL_CUSTOMERS = 100000
COUNTRIES = ('MX', 'CO', 'DO')
PLANS = ('emprendedor', 'pyme', 'pro', 'plus')
MOVEMENTS = ('new', 'expansion', 'contraction', 'churn')

Delta = namedtuple('Delta', [
    'received', 'duplicate', 'before', 'after', 'base_mrr', 'movements',
    'enriched', 'event_time'
])


def contribution(timeline):
    if timeline.country is None:
        return None
    snapshot = timeline.current()
    return (timeline.country, snapshot.plan_id, snapshot.mrr_usd,
            snapshot.plan_id is not None, timeline.initial)


def milliseconds(moment):
    return (moment - EPOCH) // timedelta(milliseconds=1)


def window_start(event_time):
    start = milliseconds(event_time)
    return start - start % WINDOW_MS


class Metrics:
    """The quantities from which the metrics are computed. They change only
    when a Delta is applied, and the Deltas travel in the same checkpoint
    epoch as the events that produced them."""

    def __init__(self):
        self.mrr_country = {}
        self.mrr_plan = {}
        self.active_country = {}
        self.initial_mrr = ZERO
        self.initial_customers = 0
        self.initial_current_mrr = ZERO
        self.initial_inactive = 0
        self.movement_totals = dict.fromkeys(MOVEMENTS, ZERO)
        self.windows = {}
        self.events_received = 0
        self.duplicates_discarded = 0
        self.enriched_emitted = 0
        self.movements_emitted = 0
        self.newest_event_ms = 0
        self.armed_for = 0
        self.last_emit = 0

    def apply(self, delta):
        if delta.received:
            self.events_received += 1
            self.duplicates_discarded += bool(delta.duplicate)
        self._apply(delta.before, -1)
        self._apply(delta.after, 1)
        self.enriched_emitted += delta.enriched
        self.movements_emitted += len(delta.movements)
        if delta.event_time is not None:
            self.newest_event_ms = max(self.newest_event_ms,
                                       milliseconds(delta.event_time))
        if delta.base_mrr is not None:
            self.initial_mrr += delta.base_mrr
            self.initial_customers += 1
        for movement_type, amount, event_time in delta.movements:
            self._apply_movement(movement_type, amount, event_time)

    def rows(self):
        mrr_total = sum((self.mrr_country.get(c, ZERO) for c in COUNTRIES),
                        ZERO)
        active_total = sum(self.active_country.get(c, 0) for c in COUNTRIES)
        rows = [('mrr_total', 'total', None, mrr_total)]
        rows += [('mrr_country', c, None, self.mrr_country.get(c, ZERO))
                 for c in COUNTRIES]
        rows += [('mrr_plan', p, None, self.mrr_plan.get(p, ZERO))
                 for p in PLANS]
        rows.append(('active_customers', 'total', None, Decimal(active_total)))
        rows += [('active_customers', c, None,
                  Decimal(self.active_country.get(c, 0))) for c in COUNTRIES]
        if active_total:
            rows.append(('arpa', 'total', None, mrr_total / active_total))
        if self.initial_mrr:
            rows.append(('nrr', 'total', None,
                         self.initial_current_mrr / self.initial_mrr))
        rows.append(('customer_churn', 'total', None,
                     Decimal(self.initial_inactive) / INITIAL_CUSTOMERS))
        quick_ratio = self._quick_ratio()
        if quick_ratio is not None:
            rows.append(('quick_ratio', 'total', None, quick_ratio))
        rows += self._movement_rows()
        rows += [
            ('events_received', 'total', None, Decimal(self.events_received)),
            ('duplicates_discarded', 'total', None,
             Decimal(self.duplicates_discarded)),
            ('initial_customers', 'total', None,
             Decimal(self.initial_customers)),
            ('initial_mrr', 'total', None, self.initial_mrr),
            ('enriched_emitted', 'total', None, Decimal(self.enriched_emitted)),
            ('movements_emitted', 'total', None,
             Decimal(self.movements_emitted))
        ]
        if self.newest_event_ms:
            rows.append(('newest_event_time', 'total', None,
                         Decimal(self.newest_event_ms) / 1000))
        return rows

    def _apply(self, item, sign):
        if item is None:
            return
        country, plan, mrr, active, initial = item
        self.mrr_country[country] = self.mrr_country.get(country,
                                                         ZERO) + sign * mrr
        if plan is not None:
            self.mrr_plan[plan] = self.mrr_plan.get(plan, ZERO) + sign * mrr
        if active:
            self.active_country[country] = self.active_country.get(country,
                                                                   0) + sign
        if initial:
            self.initial_current_mrr += sign * mrr
            if not active:
                self.initial_inactive += sign

    def _apply_movement(self, movement_type, amount, event_time):
        self.movement_totals[movement_type] += amount
        window = self.windows.setdefault(window_start(event_time),
                                         dict.fromkeys(MOVEMENTS, ZERO))
        window[movement_type] += amount
        self._prune()

    def _prune(self):
        if not self.windows:
            return
        oldest = max(self.windows) - KEPT_WINDOWS * WINDOW_MS
        for start in [s for s in self.windows if s < oldest]:
            del self.windows[start]

    def _quick_ratio(self):
        gained = self.movement_totals['new'] + self.movement_totals['expansion']
        lost = -(self.movement_totals['contraction'] +
                 self.movement_totals['churn'])
        return gained / lost if lost > 0 else None

    def _movement_rows(self):
        if not self.windows:
            return []
        newest = max(self.windows)
        rows = []
        for index in range(SNAPSHOT_WINDOWS):
            start = newest - (SNAPSHOT_WINDOWS - 1 - index) * WINDOW_MS
            window = self.windows.get(start, {})
            at = EPOCH + timedelta(milliseconds=start)
            rows += [('movement', kind, at, window.get(kind, ZERO))
                     for kind in MOVEMENTS]
        return rows


def movements_of(emissions):
    return [(emission.movement_type, emission.delta, emission.entry.event_time)
            for emission in emissions
            if emission.delta or not emission.is_correction]


def event_delta(timeline, event, quote):
    before = contribution(timeline)
    emissions, duplicate = timeline.add(event, quote)
    delta = Delta(True, duplicate, before, contribution(timeline), None,
                  movements_of(emissions), len(emissions), event['event_time'])
    return emissions, delta


def initial_delta(timeline, plan_id, country, quote):
    before = contribution(timeline)
    known = timeline.initial
    emissions = timeline.set_initial(plan_id, quote, country)
    delta = Delta(False, False, before, contribution(timeline),
                  None if known else timeline.base.mrr_usd,
                  movements_of(emissions), len(emissions), None)
    return emissions, delta


def track_event(metrics, timeline, event, quote):
    emissions, delta = event_delta(timeline, event, quote)
    metrics.apply(delta)
    return emissions


def track_initial(metrics, timeline, plan_id, country, quote):
    emissions, delta = initial_delta(timeline, plan_id, country, quote)
    metrics.apply(delta)
    return emissions
