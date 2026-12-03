from datetime import timedelta
from decimal import Decimal

import pytest
from flink_helpers import (PLAN_USD, PRICE_CHANGED_AT, START, new_book,
                           price_rows)

from flink_job.prices import PriceBook, Quote


def test_the_price_in_usd_is_exact_in_every_country():
    book = new_book()
    for country in ('CO', 'MX', 'DO'):
        for plan_id, usd in PLAN_USD.items():
            assert book.quote(plan_id, country).price_usd == usd


def test_the_price_in_usd_rounds_half_up_to_two_decimals():
    rate = Decimal('0.00025')
    assert Quote(Decimal('100'), 'COP', rate).price_usd == Decimal('0.03')
    assert Quote(Decimal('20'), 'COP', rate).price_usd == Decimal('0.01')
    assert Quote(Decimal('99.60'), 'COP', rate).price_usd == Decimal('0.02')
    assert Quote(None, 'COP', rate).price_usd == Decimal('0.00')


def changed_rows():
    return [
        (plan_id, country, currency, Decimal('600') if
         (plan_id, country) == ('pyme', 'MX') else price, START if
         (plan_id, country) == ('pyme', 'MX') else updated_at, rate)
        for plan_id, country, currency, price, updated_at, rate in price_rows()
    ]


def changed_book():
    book = new_book()
    book.update(changed_rows())
    return book


def test_an_event_keeps_the_price_in_force_at_its_time():
    book = changed_book()
    before_the_change = START - timedelta(seconds=5)
    after_the_change = START + timedelta(seconds=5)

    assert book.quote('pyme', 'MX', before_the_change).price_local == 500
    assert book.quote('pyme', 'MX', after_the_change).price_local == 600
    assert book.quote('pyme', 'MX').price_local == 600


def test_an_event_older_than_every_version_uses_the_oldest():
    book = changed_book()
    long_ago = PRICE_CHANGED_AT - timedelta(days=30)
    assert book.quote('pyme', 'MX', long_ago).price_local == 500


def test_only_the_other_plans_keep_their_price_after_a_change():
    book = changed_book()
    assert book.quote('pro', 'MX', START).price_local == 1000
    assert book.quote('pyme', 'CO', START).price_local == 100000


def test_reading_the_same_rows_again_adds_no_version():
    book = changed_book()
    for _ in range(20):
        book.update(changed_rows())
    old_time = START - timedelta(seconds=5)
    assert book.quote('pyme', 'MX', old_time).price_local == 500
    assert book.quote('pyme', 'MX').price_local == 600


def test_only_the_recent_versions_are_kept():
    book = PriceBook()
    for number in range(30):
        book.update([('pyme', 'MX', 'MXN', Decimal(500 + number),
                      START + timedelta(seconds=number), Decimal('0.05'))])
    assert book.quote('pyme', 'MX').price_local == 529
    assert book.quote('pyme', 'MX', START).price_local == 520


def test_a_plan_that_does_not_exist_is_rejected():
    book = new_book()
    with pytest.raises(KeyError):
        book.quote('gold', 'MX')
    with pytest.raises(KeyError):
        book.quote('pyme', 'AR')


def test_a_churn_quote_has_no_price_but_keeps_the_currency_and_the_rate():
    quote = new_book().quote(None, 'DO')
    assert (quote.price_local, quote.currency,
            quote.fx_rate) == (None, 'DOP', Decimal('0.02'))
