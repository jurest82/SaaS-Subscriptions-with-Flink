import time
from datetime import datetime, timezone
from decimal import Decimal

from pyflink.common import Row, Types
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import MapStateDescriptor

from flink_job.metrics import Metrics

TICK_MS = 500
STATE_KEY = 'metrics'
METRIC_FIELDS = [
    ('metric', Types.STRING()),
    ('dimension', Types.STRING()),
    ('window_start', Types.SQL_TIMESTAMP()),
    ('value', Types.BIG_DEC()),
    ('emitted_at', Types.SQL_TIMESTAMP()),
]
METRIC_TYPE = Types.ROW_NAMED([name for name, _ in METRIC_FIELDS],
                              [kind for _, kind in METRIC_FIELDS])


def naive(value):
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def now_ms():
    return int(time.time() * 1000)


def snapshot(metrics):
    emitted_at = naive(datetime.now(timezone.utc))
    for metric, dimension, window, value in metrics.rows():
        yield Row(metric, dimension,
                  naive(window) if window else None, value, emitted_at)
    yield Row('snapshot_end', 'total', None, Decimal(0), emitted_at)


class MetricsCombiner(KeyedProcessFunction):
    """Applies the deltas that the processor sends, one per event, and writes
    the rows of the metrics every tick. The snapshot also goes out with an
    element when its timer is late, so a lost timer cannot stop the metrics
    while events flow."""

    def __init__(self):
        self.state = None

    def open(self, runtime_context):
        self.state = runtime_context.get_map_state(
            MapStateDescriptor('metrics', Types.STRING(),
                               Types.PICKLED_BYTE_ARRAY()))

    def process_element(self, value, ctx):
        metrics = self.state.get(STATE_KEY) or Metrics()
        metrics.apply(value)
        now = now_ms()
        if now - metrics.armed_for > 2 * TICK_MS:
            self._arm(ctx, metrics, now)
        if now - metrics.last_emit >= TICK_MS:
            metrics.last_emit = now
            self.state.put(STATE_KEY, metrics)
            yield from snapshot(metrics)
        else:
            self.state.put(STATE_KEY, metrics)

    def on_timer(self, timestamp, ctx):  # pylint: disable=unused-argument
        metrics = self.state.get(STATE_KEY) or Metrics()
        now = now_ms()
        self._arm(ctx, metrics, now)
        metrics.last_emit = now
        self.state.put(STATE_KEY, metrics)
        yield from snapshot(metrics)

    @staticmethod
    def _arm(ctx, metrics, now):
        metrics.armed_for = now - now % TICK_MS + TICK_MS
        ctx.timer_service().register_processing_time_timer(metrics.armed_for)
