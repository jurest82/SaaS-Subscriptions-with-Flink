CREATE TABLE IF NOT EXISTS fx_rates (
    currency char(3) PRIMARY KEY,
    rate_to_usd numeric(18, 8) NOT NULL CHECK (rate_to_usd > 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS plans (
    plan_id text NOT NULL,
    plan_name text NOT NULL,
    country char(2) NOT NULL,
    currency char(3) NOT NULL REFERENCES fx_rates (currency),
    monthly_price numeric(12, 2) NOT NULL CHECK (monthly_price > 0),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (plan_id, country)
);

CREATE OR REPLACE FUNCTION touch_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS plans_touch_updated_at ON plans;
CREATE TRIGGER plans_touch_updated_at
    BEFORE UPDATE ON plans
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
