from decimal import Decimal

import pytest

from backend.validation import validate_price


def test_a_good_price_is_returned_as_a_decimal():
    assert validate_price('pyme', 'MX', 120) == Decimal('120')
    assert validate_price('plus', 'CO', '400000.50') == Decimal('400000.50')
    assert validate_price('pro', 'DO', 99.5) == Decimal('99.5')


@pytest.mark.parametrize('plan,country,price', [
    ('gold', 'MX', 10),
    ('pyme', 'AR', 10),
    ('pyme', 'MX', 0),
    ('pyme', 'MX', -5),
    ('pyme', 'MX', 10.001),
    ('pyme', 'MX', 'abc'),
    ('pyme', 'MX', None),
    ('pyme', 'MX', True),
    ('pyme', 'MX', float('nan')),
    ('pyme', 'MX', 10**12),
])
def test_a_bad_request_is_rejected(plan, country, price):
    with pytest.raises(ValueError):
        validate_price(plan, country, price)
