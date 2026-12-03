from datetime import datetime, timedelta, timezone
from decimal import Decimal

from flink_job.prices import PriceBook

START = datetime(2026, 1, 15, 10, 0, tzinfo=timezone.utc)
PRICE_CHANGED_AT = START - timedelta(days=1)
PLAN_USD = {
    'emprendedor': Decimal('10.00'),
    'pyme': Decimal('25.00'),
    'pro': Decimal('50.00'),
    'plus': Decimal('100.00')
}
LOCAL_PRICES = {
    'CO': ('COP', Decimal('0.00025'), [40000, 100000, 200000, 400000]),
    'MX': ('MXN', Decimal('0.05'), [200, 500, 1000, 2000]),
    'DO': ('DOP', Decimal('0.02'), [500, 1250, 2500, 5000])
}


def price_rows(updated_at=PRICE_CHANGED_AT):
    return [(plan_id, country, currency, Decimal(prices[index]), updated_at,
             rate)
            for country, (currency, rate, prices) in LOCAL_PRICES.items()
            for index, plan_id in enumerate(PLAN_USD)]


def new_book():
    book = PriceBook()
    book.update(price_rows())
    return book


def make_event(number, event_type, plan_id, seconds, country='MX'):
    return {
        'event_id': f'E{number:06d}',
        'event_time': START + timedelta(seconds=seconds),
        'customer_id': 'C000001',
        'country': country,
        'segment': 'pyme',
        'event_type': event_type,
        'plan_id': plan_id
    }


def quote_for(book, event):
    return book.quote(event['plan_id'], event['country'], event['event_time'])


def generator_arrivals(engine, seconds, rate):
    arrivals = []
    for index in range(seconds * rate):
        now = START + timedelta(seconds=index / rate)
        engine.generate(now)
        arrivals += list(engine.due(now))
    arrivals += [event for _, event, _ in engine.drain()]
    return arrivals
