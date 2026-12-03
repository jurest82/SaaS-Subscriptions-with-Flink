from collections import Counter

from generator.population import PLANS, build_initial_customers


def test_the_customers_are_spread_exactly():
    customers = build_initial_customers()
    by_country = Counter(c['country'] for c in customers)
    assert by_country == {
        'MX': 45000,
        'CO': 35000,
        'DO': 20000
    }

    by_plan = Counter((c['country'], c['plan_id']) for c in customers)
    for country, count in by_country.items():
        for plan in PLANS:
            assert by_plan[(country, plan)] == count // 4

    pymes = Counter((c['country'], c['plan_id'])
                    for c in customers
                    if c['segment'] == 'pyme')
    for key, count in by_plan.items():
        assert pymes[key] == count * 7 // 10


def test_the_identifiers_are_unique_and_sequential():
    customers = build_initial_customers()
    assert [c['customer_id']
            for c in customers] == [f'C{i:06d}' for i in range(100000)]


def test_two_loads_are_identical():
    assert build_initial_customers() == build_initial_customers()


def test_the_seed_changes_the_load():
    assert build_initial_customers(1) != build_initial_customers(2)


def test_the_first_customers_never_change():
    assert build_initial_customers()[:3] == [{
        'customer_id': 'C000000',
        'country': 'MX',
        'segment': 'pyme',
        'plan_id': 'emprendedor'
    }, {
        'customer_id': 'C000001',
        'country': 'DO',
        'segment': 'contador',
        'plan_id': 'plus'
    }, {
        'customer_id': 'C000002',
        'country': 'DO',
        'segment': 'pyme',
        'plan_id': 'emprendedor'
    }]
