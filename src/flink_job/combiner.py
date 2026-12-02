from datetime import datetime, timezone
from decimal import Decimal

from pyflink.common import Row, Types
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import (MapStateDescriptor, ValueStateDescriptor)

from flink_job.metrics import Metrics

TICK_MS = 500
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


def arm(service):
    now = service.current_processing_time()
    service.register_processing_time_timer(now - now % TICK_MS + TICK_MS)


class MetricsCombiner(KeyedProcessFunction):
    """Keeps the latest partial of every bucket and, every tick, adds them up
    and writes the rows of the metrics."""

    def __init__(self):
        self.parts = None
        self.armed = None

    def open(self, runtime_context):
        self.parts = runtime_context.get_map_state(
            MapStateDescriptor('parts', Types.INT(),
                               Types.PICKLED_BYTE_ARRAY()))
        self.armed = runtime_context.get_state(
            ValueStateDescriptor('armed', Types.BOOLEAN()))

    def process_element(self, value, ctx):
        bucket, metrics = value
        self.parts.put(bucket, metrics)
        if not self.armed.value():
            self.armed.update(True)
            arm(ctx.timer_service())
        return []

    def on_timer(self, timestamp, ctx):  # pylint: disable=unused-argument
        arm(ctx.timer_service())
        emitted_at = naive(datetime.now(timezone.utc))
        combined = Metrics.combine(list(self.parts.values()))
        for metric, dimension, window, value in combined.rows():
            yield Row(metric, dimension,
                      naive(window) if window else None, value, emitted_at)
        yield Row('snapshot_end', 'total', None, Decimal(0), emitted_at)
