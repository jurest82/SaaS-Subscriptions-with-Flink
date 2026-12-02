from datetime import datetime, timezone

from pyflink.common import Row, Types
from pyflink.datastream import OutputTag
from pyflink.datastream.functions import KeyedCoProcessFunction
from pyflink.datastream.state import MapStateDescriptor

from flink_job.metrics import Metrics, track_event, track_initial
from flink_job.prices import PriceBook, PricePoller
from flink_job.timeline import Timeline

ENRICHED_FIELDS = [
    ('event_id', Types.STRING()),
    ('event_time', Types.SQL_TIMESTAMP()),
    ('customer_id', Types.STRING()),
    ('country', Types.STRING()),
    ('segment', Types.STRING()),
    ('event_type', Types.STRING()),
    ('plan_id', Types.STRING()),
    ('previous_plan_id', Types.STRING()),
    ('previous_price_local', Types.BIG_DEC()),
    ('new_price_local', Types.BIG_DEC()),
    ('currency', Types.STRING()),
    ('fx_rate_to_usd', Types.BIG_DEC()),
    ('mrr_before_usd', Types.BIG_DEC()),
    ('mrr_after_usd', Types.BIG_DEC()),
    ('is_correction', Types.BOOLEAN()),
    ('processed_at', Types.SQL_TIMESTAMP()),
]
MOVEMENT_FIELDS = [
    ('event_id', Types.STRING()),
    ('customer_id', Types.STRING()),
    ('country', Types.STRING()),
    ('segment', Types.STRING()),
    ('event_time', Types.SQL_TIMESTAMP()),
    ('mrr_delta_usd', Types.BIG_DEC()),
    ('movement_type', Types.STRING()),
    ('is_correction', Types.BOOLEAN()),
    ('processed_at', Types.SQL_TIMESTAMP()),
]


def row_type(fields):
    return Types.ROW_NAMED([name for name, _ in fields],
                           [kind for _, kind in fields])


ENRICHED_TYPE = row_type(ENRICHED_FIELDS)
MOVEMENT_TYPE = row_type(MOVEMENT_FIELDS)
MOVEMENTS = OutputTag('movements', MOVEMENT_TYPE)
PARTIALS = OutputTag('partials', Types.PICKLED_BYTE_ARRAY())
METRICS_KEY = '__metrics__'
TICK_MS = 500


def utc(value):
    return value.replace(tzinfo=timezone.utc)


def naive(value):
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def enriched_row(customer_id, emission, processed_at):
    entry = emission.entry
    return Row(entry.event_id, naive(entry.event_time), customer_id,
               entry.country, entry.segment, entry.event_type, entry.plan_id,
               entry.before.plan_id, entry.before.price_local,
               entry.after.price_local, entry.currency, entry.fx_rate,
               entry.before.mrr_usd, entry.after.mrr_usd,
               emission.is_correction, processed_at)


def movement_row(customer_id, emission, processed_at):
    entry = emission.entry
    return Row(entry.event_id, customer_id, entry.country, entry.segment,
               naive(entry.event_time), emission.delta, emission.movement_type,
               emission.is_correction, processed_at)


class MembershipProcessor(KeyedCoProcessFunction):
    """Keeps a Timeline per customer and emits the enriched events and the
    MRR movements, which go out through a side output."""

    def __init__(self, database_url):
        self.database_url = database_url
        self.state = None
        self.book = None
        self.poller = None

    def open(self, runtime_context):
        self.state = runtime_context.get_map_state(
            MapStateDescriptor('timelines', Types.STRING(),
                               Types.PICKLED_BYTE_ARRAY()))
        self.book = PriceBook()
        self.poller = PricePoller(self.book, self.database_url)
        self.poller.start()

    def close(self):
        self.poller.stop()

    def process_element1(self, value, ctx):  # pylint: disable=unused-argument
        event = {
            'event_id': value.event_id,
            'event_time': utc(value.event_time),
            'country': value.country,
            'segment': value.segment,
            'event_type': value.event_type,
            'plan_id': value.plan_id
        }
        quote = self.book.quote(event['plan_id'], event['country'],
                                event['event_time'])
        timeline = self.state.get(value.customer_id) or Timeline()
        metrics = self.state.get(METRICS_KEY) or Metrics()
        emissions = track_event(metrics, timeline, event, quote)
        self.state.put(value.customer_id, timeline)
        self._save(ctx, metrics)
        yield from self._emit(value.customer_id, emissions)

    def process_element2(self, value, ctx):  # pylint: disable=unused-argument
        quote = self.book.quote(value.plan_id, value.country)
        timeline = self.state.get(value.customer_id) or Timeline()
        metrics = self.state.get(METRICS_KEY) or Metrics()
        emissions = track_initial(metrics, timeline, value.plan_id,
                                  value.country, quote)
        self.state.put(value.customer_id, timeline)
        self._save(ctx, metrics)
        yield from self._emit(value.customer_id, emissions)

    def on_timer(self, timestamp, ctx):  # pylint: disable=unused-argument
        metrics = self.state.get(METRICS_KEY)
        self._arm(ctx)
        if metrics is not None and metrics.dirty:
            metrics.dirty = False
            self.state.put(METRICS_KEY, metrics)
            yield PARTIALS, (ctx.get_current_key(), metrics)

    def _save(self, ctx, metrics):
        if not metrics.timer_armed:
            metrics.timer_armed = True
            self._arm(ctx)
        self.state.put(METRICS_KEY, metrics)

    @staticmethod
    def _arm(ctx):
        service = ctx.timer_service()
        now = service.current_processing_time()
        service.register_processing_time_timer(now - now % TICK_MS + TICK_MS)

    @staticmethod
    def _emit(customer_id, emissions):
        processed_at = naive(datetime.now(timezone.utc))
        for emission in emissions:
            yield enriched_row(customer_id, emission, processed_at)
            if emission.delta or not emission.is_correction:
                yield MOVEMENTS, movement_row(customer_id, emission,
                                              processed_at)
