import logging
import threading
import time
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal
from typing import Optional

import psycopg

LOGGER = logging.getLogger(__name__)

CENT = Decimal('0.01')
KEPT_VERSIONS = 10
POLL_SECONDS = 1.0
QUERY = ('SELECT p.plan_id, p.country, p.currency, p.monthly_price, '
         'p.updated_at, f.rate_to_usd '
         'FROM plans p JOIN fx_rates f USING (currency)')


@dataclass(frozen=True)
class Quote:
    price_local: Optional[Decimal]
    currency: str
    fx_rate: Decimal

    @property
    def price_usd(self):
        if self.price_local is None:
            return Decimal('0.00')
        return (self.price_local * self.fx_rate).quantize(
            CENT, rounding=ROUND_HALF_UP)


class PriceBook:
    """The recent versions of every price, with the time they took effect."""

    def __init__(self):
        self._state = ({}, {})

    def update(self, rows):
        plans = dict(self._state[0])
        currencies = {}
        for plan_id, country, currency, price, updated_at, rate in rows:
            versions = plans.get((plan_id, country), ())
            if not versions or versions[-1][0] != updated_at:
                versions = (versions + ((updated_at, price), ))[-KEPT_VERSIONS:]
            plans[(plan_id, country)] = versions
            currencies[country] = (currency, rate)
        self._state = (plans, currencies)

    def quote(self, plan_id, country, at=None):
        plans, currencies = self._state
        currency, rate = currencies[country]
        if plan_id is None:
            return Quote(None, currency, rate)
        versions = plans[(plan_id, country)]
        if at is None:
            return Quote(versions[-1][1], currency, rate)
        for effective_from, price in reversed(versions):
            if effective_from <= at:
                return Quote(price, currency, rate)
        return Quote(versions[0][1], currency, rate)


class PricePoller:

    def __init__(self, book, database_url, interval=POLL_SECONDS):
        self.book = book
        self.database_url = database_url
        self.interval = interval
        self.stop_event = threading.Event()
        self.thread = None

    def start(self):
        while True:
            try:
                with psycopg.connect(self.database_url,
                                     connect_timeout=5) as connection:
                    self._load(connection)
                break
            except psycopg.Error as error:
                LOGGER.warning('The prices are not available yet: %s', error)
                time.sleep(self.interval)
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_event.set()

    def _load(self, connection):
        self.book.update(connection.execute(QUERY).fetchall())

    def _run(self):
        connection = None
        while not self.stop_event.wait(self.interval):
            try:
                if connection is None or connection.closed:
                    connection = psycopg.connect(self.database_url,
                                                 autocommit=True,
                                                 connect_timeout=5)
                self._load(connection)
            except psycopg.Error as error:
                LOGGER.warning('The prices were not refreshed: %s', error)
                connection = None
