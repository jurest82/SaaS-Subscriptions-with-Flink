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


def contribution(timeline):
    if timeline.country is None:
        return None
    snapshot = timeline.current()
    return (timeline.country, snapshot.plan_id, snapshot.mrr_usd,
            snapshot.plan_id is not None, timeline.initial)


def window_start(event_time):
    milliseconds = (event_time - EPOCH) // timedelta(milliseconds=1)
    return milliseconds - milliseconds % WINDOW_MS


class Metrics:
    """The additive quantities from which the metrics are computed.

    Every quantity is cumulative, so the partial of a bucket can be sent again
    and the sum of the partials never counts anything twice."""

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
        self.dirty = False
        self.timer_armed = False

    def received(self, duplicate):
        self.events_received += 1
        self.duplicates_discarded += bool(duplicate)
        self.dirty = True

    def apply_change(self, before, after):
        self._apply(before, -1)
        self._apply(after, 1)
        self.dirty = True

    def register_initial(self, base_mrr):
        self.initial_mrr += base_mrr
        self.initial_customers += 1
        self.dirty = True

    def apply_movement(self, movement_type, delta, event_time):
        self.movement_totals[movement_type] += delta
        start = window_start(event_time)
        window = self.windows.setdefault(start, dict.fromkeys(MOVEMENTS, ZERO))
        window[movement_type] += delta
        self._prune()
        self.dirty = True

    def add(self, other):
        for country, value in other.mrr_country.items():
            self.mrr_country[country] = self.mrr_country.get(country,
                                                             ZERO) + value
        for plan, value in other.mrr_plan.items():
            self.mrr_plan[plan] = self.mrr_plan.get(plan, ZERO) + value
        for country, value in other.active_country.items():
            self.active_country[country] = self.active_country.get(country,
                                                                   0) + value
        self.initial_mrr += other.initial_mrr
        self.initial_customers += other.initial_customers
        self.initial_current_mrr += other.initial_current_mrr
        self.initial_inactive += other.initial_inactive
        for kind, value in other.movement_totals.items():
            self.movement_totals[kind] += value
        for start, window in other.windows.items():
            mine = self.windows.setdefault(start,
                                           dict.fromkeys(MOVEMENTS, ZERO))
            for kind, value in window.items():
                mine[kind] += value
        self.events_received += other.events_received
        self.duplicates_discarded += other.duplicates_discarded
        self._prune()

    @staticmethod
    def combine(parts):
        total = Metrics()
        for part in parts:
            total.add(part)
        return total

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
        rows += [('events_received', 'total', None,
                  Decimal(self.events_received)),
                 ('duplicates_discarded', 'total', None,
                  Decimal(self.duplicates_discarded)),
                 ('initial_customers', 'total', None,
                  Decimal(self.initial_customers)),
                 ('initial_mrr', 'total', None, self.initial_mrr)]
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


def track_movements(metrics, emissions):
    for emission in emissions:
        if emission.delta or not emission.is_correction:
            metrics.apply_movement(emission.movement_type, emission.delta,
                                   emission.entry.event_time)


def track_event(metrics, timeline, event, quote):
    before = contribution(timeline)
    emissions, duplicate = timeline.add(event, quote)
    metrics.received(duplicate)
    metrics.apply_change(before, contribution(timeline))
    track_movements(metrics, emissions)
    return emissions


def track_initial(metrics, timeline, plan_id, country, quote):
    before = contribution(timeline)
    known = timeline.initial
    emissions = timeline.set_initial(plan_id, quote, country)
    metrics.apply_change(before, contribution(timeline))
    if not known:
        metrics.register_initial(timeline.base.mrr_usd)
    track_movements(metrics, emissions)
    return emissions
