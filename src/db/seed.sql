BEGIN;

DELETE FROM plans;
DELETE FROM fx_rates;

INSERT INTO fx_rates (currency, rate_to_usd) VALUES
    ('COP', 0.00025),
    ('MXN', 0.05),
    ('DOP', 0.02);

INSERT INTO plans (plan_id, plan_name, country, currency, monthly_price) VALUES
    ('emprendedor', 'Emprendedor', 'CO', 'COP', 40000),
    ('pyme', 'Pyme', 'CO', 'COP', 100000),
    ('pro', 'Pro', 'CO', 'COP', 200000),
    ('plus', 'Plus', 'CO', 'COP', 400000),
    ('emprendedor', 'Emprendedor', 'MX', 'MXN', 200),
    ('pyme', 'Pyme', 'MX', 'MXN', 500),
    ('pro', 'Pro', 'MX', 'MXN', 1000),
    ('plus', 'Plus', 'MX', 'MXN', 2000),
    ('emprendedor', 'Emprendedor', 'DO', 'DOP', 500),
    ('pyme', 'Pyme', 'DO', 'DOP', 1250),
    ('pro', 'Pro', 'DO', 'DOP', 2500),
    ('plus', 'Plus', 'DO', 'DOP', 5000);

COMMIT;
