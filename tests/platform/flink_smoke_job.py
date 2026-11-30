from pyflink.table import EnvironmentSettings, TableEnvironment

KAFKA = 'kafka:9092'
REGISTRY = 'http://schema-registry:8081'

SOURCE_DDL = f"""
CREATE TABLE membership_events (
    event_id STRING,
    event_time TIMESTAMP(3),
    customer_id STRING,
    country STRING,
    segment STRING,
    event_type STRING,
    plan_id STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'membership_events',
    'properties.bootstrap.servers' = '{KAFKA}',
    'properties.group.id' = 'smoke',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'avro-confluent',
    'avro-confluent.url' = '{REGISTRY}'
)
"""

SINK_DDL = f"""
CREATE TABLE smoke_out (
    kafka_key STRING,
    event_id STRING,
    customer_id STRING,
    plan_id STRING,
    mrr_usd DECIMAL(12, 2),
    event_time TIMESTAMP(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'smoke_out',
    'properties.bootstrap.servers' = '{KAFKA}',
    'properties.transaction.timeout.ms' = '600000',
    'sink.delivery-guarantee' = 'exactly-once',
    'sink.transactional-id-prefix' = 'smoke',
    'key.format' = 'raw',
    'key.fields' = 'kafka_key',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '{REGISTRY}',
    'value.fields-include' = 'EXCEPT_KEY'
)
"""

INSERT_SQL = """
INSERT INTO smoke_out
SELECT
    customer_id,
    event_id,
    customer_id,
    plan_id,
    CAST(
        CAST(
            CASE plan_id
                WHEN 'emprendedor' THEN 40000
                WHEN 'pyme' THEN 100000
                WHEN 'pro' THEN 200000
                WHEN 'plus' THEN 400000
            END AS DECIMAL(12, 2)
        ) * CAST('0.00025' AS DECIMAL(18, 8)) AS DECIMAL(12, 2)
    ),
    event_time
FROM membership_events
"""


def main():
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    config = t_env.get_config()
    config.set('pipeline.name', 'smoke')
    config.set('parallelism.default', '3')
    config.set('execution.checkpointing.interval', '2 s')
    t_env.execute_sql(SOURCE_DDL)
    t_env.execute_sql(SINK_DDL)
    t_env.execute_sql(INSERT_SQL)


if __name__ == '__main__':
    main()
