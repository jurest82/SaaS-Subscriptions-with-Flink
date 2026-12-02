from decimal import Decimal, InvalidOperation

PLANS = ('emprendedor', 'pyme', 'pro', 'plus')
COUNTRIES = ('MX', 'CO', 'DO')
MAX_PRICE = Decimal('9999999999.99')


def validate_price(plan_id, country, price):
    if plan_id not in PLANS:
        raise ValueError(f'unknown plan: {plan_id}')
    if country not in COUNTRIES:
        raise ValueError(f'unknown country: {country}')
    if isinstance(price, bool):
        raise ValueError('the price must be a number')
    try:
        value = Decimal(str(price))
    except InvalidOperation as error:
        raise ValueError('the price must be a number') from error
    if not value.is_finite() or value <= 0:
        raise ValueError('the price must be greater than zero')
    if value.as_tuple().exponent < -2:
        raise ValueError('the price has at most 2 decimals')
    if value > MAX_PRICE:
        raise ValueError('the price is too large')
    return value
