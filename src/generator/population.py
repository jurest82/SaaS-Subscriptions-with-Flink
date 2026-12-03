import random

SEED = 42
COUNTRIES = {
    'MX': 45000,
    'CO': 35000,
    'DO': 20000
}
PLANS = ['emprendedor', 'pyme', 'pro', 'plus']
PYME_SHARE = 0.7


def build_initial_customers(seed=SEED):
    rng = random.Random(seed)
    rows = []
    for country, count in COUNTRIES.items():
        per_plan = count // len(PLANS)
        pymes = per_plan * 7 // 10
        for plan in PLANS:
            rows += [(country, plan, 'pyme')] * pymes
            rows += [(country, plan, 'contador')] * (per_plan - pymes)
    rng.shuffle(rows)
    return [{
        'customer_id': f'C{index:06d}',
        'country': country,
        'segment': segment,
        'plan_id': plan
    } for index, (country, plan, segment) in enumerate(rows)]
