from collections import deque
from datetime import timezone
from decimal import Decimal

HISTORY_SIZE = 300
COUNTRIES = ('MX', 'CO', 'DO')
PLANS = ('emprendedor', 'pyme', 'pro', 'plus')
MOVEMENTS = ('new', 'expansion', 'contraction', 'churn')


class Assembler:
    """Groups the rows of the topic `metrics` by tick and delivers a snapshot
    when its `snapshot_end` row arrives."""

    def __init__(self):
        self.pending = {}

    def feed(self, row):
        rows = self.pending.setdefault(row['emitted_at'], {})
        if row['metric'] == 'snapshot_end':
            del self.pending[row['emitted_at']]
            for stale in [t for t in self.pending if t < row['emitted_at']]:
                del self.pending[stale]
            return {
                'emitted_at': row['emitted_at'],
                'rows': rows
            }
        rows[(row['metric'], row['dimension'],
              row['window_start'])] = Decimal(row['value'])
        return None


def _number(value, digits=2):
    if value is None:
        return None
    rounded = round(float(value), digits)
    return int(rounded) if digits == 0 else rounded


def metrics_view(snapshot):
    rows = snapshot['rows']

    def one(metric, dimension='total'):
        return rows.get((metric, dimension, None))

    windows = {}
    for (metric, dimension, start), value in rows.items():
        if metric == 'movement':
            windows.setdefault(start, dict.fromkeys(MOVEMENTS, 0.0))
            windows[start][dimension] = _number(value)
    return {
        'mrr_total': _number(one('mrr_total')),
        'mrr_country': {
            c: _number(one('mrr_country', c))
            for c in COUNTRIES
        },
        'mrr_plan': {
            p: _number(one('mrr_plan', p))
            for p in PLANS
        },
        'active_customers': {
            key: _number(one('active_customers', key), 0)
            for key in ('total', ) + COUNTRIES
        },
        'arpa': _number(one('arpa')),
        'nrr': _number(one('nrr'), 6),
        'customer_churn': _number(one('customer_churn'), 6),
        'quick_ratio': _number(one('quick_ratio'), 4),
        'movements': [{
            'window_start': start.astimezone(timezone.utc).isoformat(),
            **windows[start]
        } for start in sorted(windows)],
        'initial_customers': _number(one('initial_customers'), 0),
        'initial_mrr': _number(one('initial_mrr')),
        'events_received': _number(one('events_received'), 0),
        'duplicates_discarded': _number(one('duplicates_discarded'), 0)
    }


def _rate(previous, current, metric):
    seconds = (current['emitted_at'] - previous['emitted_at']).total_seconds()
    if seconds <= 0:
        return 0.0
    key = (metric, 'total', None)
    delta = current['rows'].get(key, 0) - previous['rows'].get(key, 0)
    return round(max(float(delta), 0.0) / seconds, 1)


def pipeline_view(previous, current, received_at):
    """`received_at` is the epoch time in seconds at which the backend got the
    snapshot."""
    newest = current['rows'].get(('newest_event_time', 'total', None))
    rates = {
        'membership_events':
            _rate(previous, current, 'events_received'),
        'membership_events_enriched':
            _rate(previous, current, 'enriched_emitted'),
        'mrr_movements':
            _rate(previous, current, 'movements_emitted')
    } if previous else {
        'membership_events': 0.0,
        'membership_events_enriched': 0.0,
        'mrr_movements': 0.0
    }
    traffic = rates['membership_events'] > 0
    return {
        'events_per_second':
            rates,
        'latency_seconds':
            None if newest is None or not traffic else round(
                max(received_at - float(newest), 0.0), 2)
    }


def lag_seconds(lag_events, events_per_second):
    if lag_events is None:
        return None
    if events_per_second <= 0:
        return 0.0 if lag_events == 0 else None
    return round(lag_events / events_per_second, 2)


def verification_view(rows, summary, generator_state, lag_events):
    """The three amounts of Verification, as exact decimals in strings.
    `rows` are the rows of the latest snapshot of the metrics and `summary`
    is what the verifier stored. The comparison only means something when
    the generator is paused, Flink has processed everything it was sent (no
    lag) and the verifier has stored every message that Flink says it wrote.
    Flink publishes the metrics a little before it commits the messages, so
    the pause alone is not enough."""
    if rows is None or summary is None:
        return None
    dashboard = rows.get(('mrr_total', 'total', None))
    initial = rows.get(('initial_mrr', 'total', None))
    emitted = rows.get(('movements_emitted', 'total', None))
    if dashboard is None or initial is None or emitted is None:
        return None
    stored = initial + Decimal(summary['sum'])
    caught_up = summary['rows'] == int(emitted)
    generator_paused = generator_state == 'paused'
    drained = lag_events == 0
    return {
        'paused': generator_paused and drained and caught_up,
        'generator_paused': generator_paused,
        'caught_up': caught_up,
        'flink_lag_events': lag_events,
        'dashboard_mrr': str(dashboard),
        'stored_mrr': str(stored),
        'difference': str(dashboard - stored),
        'stored_rows': summary['rows'],
        'emitted_rows': int(emitted)
    }


class History(deque):

    def __init__(self):
        super().__init__(maxlen=HISTORY_SIZE)
