import os
import time
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

DB_PATH = Path(__file__).resolve().parents[2] / 'src' / 'db'
DATABASE_URL = os.environ.get('DATABASE_URL',
                              'postgresql://saas:saas@postgres:5432/saas')

STARTUP_WAIT_SECONDS = 180
COUNTRIES = {'CO', 'MX', 'DO'}
PLAN_USD_PRICES = {
    'emprendedor': Decimal('10'),
    'pyme': Decimal('25'),
    'pro': Decimal('50'),
    'plus': Decimal('100')
}


def run_script(connection, file_name):
    with open(DB_PATH / file_name, encoding='utf-8') as script_file:
        connection.execute(script_file.read())


@pytest.fixture(name='db')
def fixture_db():
    deadline = time.time() + STARTUP_WAIT_SECONDS
    while True:
        try:
            connection = psycopg.connect(DATABASE_URL,
                                         autocommit=True,
                                         connect_timeout=5)
            break
        except psycopg.OperationalError as error:
            if time.time() > deadline:
                pytest.fail(f'PostgreSQL is not available at {DATABASE_URL}. '
                            f'The development container starts it. {error}')
            time.sleep(3)
    with connection:
        run_script(connection, 'schema.sql')
        run_script(connection, 'seed.sql')
        try:
            yield connection
        finally:
            run_script(connection, 'seed.sql')


def test_every_plan_exists_in_every_country(db):
    rows = db.execute('SELECT plan_id, country FROM plans').fetchall()
    assert set(rows) == {(plan_id, country)
                         for plan_id in PLAN_USD_PRICES
                         for country in COUNTRIES}


def test_each_country_uses_its_own_currency(db):
    rows = db.execute('SELECT DISTINCT country, currency FROM plans').fetchall()
    assert set(rows) == {('CO', 'COP'), ('MX', 'MXN'), ('DO', 'DOP')}


def test_the_prices_in_usd_are_exact_in_every_country(db):
    rows = db.execute(
        'SELECT p.plan_id, p.monthly_price * f.rate_to_usd '
        'FROM plans p JOIN fx_rates f USING (currency)').fetchall()
    assert len(rows) == 12
    for plan_id, price_usd in rows:
        assert price_usd == PLAN_USD_PRICES[plan_id]


def test_a_price_of_zero_is_rejected(db):
    with pytest.raises(psycopg.errors.CheckViolation):
        db.execute('UPDATE plans SET monthly_price = 0')


def test_a_rate_of_zero_is_rejected(db):
    with pytest.raises(psycopg.errors.CheckViolation):
        db.execute('UPDATE fx_rates SET rate_to_usd = 0')


def test_a_plan_with_an_unknown_currency_is_rejected(db):
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        db.execute("INSERT INTO plans VALUES ('pro', 'Pro', 'AR', 'ARS', 1000)")


def test_the_seed_restores_a_changed_price(db):
    db.execute("UPDATE plans SET monthly_price = 999 "
               "WHERE plan_id = 'pro' AND country = 'CO'")
    run_script(db, 'seed.sql')
    price = db.execute("SELECT monthly_price FROM plans "
                       "WHERE plan_id = 'pro' AND country = 'CO'").fetchone()[0]
    assert price == Decimal('200000')


def test_changing_a_price_moves_its_updated_at_forward(db):
    query = ("SELECT updated_at FROM plans "
             "WHERE plan_id = 'pro' AND country = 'CO'")
    before = db.execute(query).fetchone()[0]
    db.execute("UPDATE plans SET monthly_price = 210000 "
               "WHERE plan_id = 'pro' AND country = 'CO'")
    after = db.execute(query).fetchone()[0]
    assert after > before


def test_a_price_that_does_not_change_keeps_its_updated_at(db):
    query = ("SELECT updated_at FROM plans "
             "WHERE plan_id = 'pro' AND country = 'MX'")
    before = db.execute(query).fetchone()[0]
    db.execute("UPDATE plans SET monthly_price = 210000 "
               "WHERE plan_id = 'pro' AND country = 'CO'")
    assert db.execute(query).fetchone()[0] == before
