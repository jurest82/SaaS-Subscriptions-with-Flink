import os
import zlib

from pyflink.common import Configuration, Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment

from flink_job.processor import (ENRICHED_TYPE, MOVEMENTS, MembershipProcessor)

KAFKA = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
REGISTRY = os.environ.get('SCHEMA_REGISTRY_URL', 'http://schema-registry:8081')
DATABASE_URL = os.environ.get('DATABASE_URL',
                              'postgresql://saas:saas@postgres:5432/saas')

BUCKETS = 48

SETTINGS = {
    'pipeline.name':
        'membership',
    'parallelism.default':
        '3',
    'state.backend.type':
        'rocksdb',
    'execution.checkpointing.interval':
        '1 s',
    'execution.checkpointing.mode':
        'EXACTLY_ONCE',
    'execution.checkpointing.incremental':
        'true',
    'execution.checkpointing.externalized-checkpoint-retention':
        'RETAIN_ON_CANCELLATION',
    'python.fn-execution.bundle.time':
        '20',
    'python.map-state.read-cache-size':
        '20000',
    'python.map-state.write-cache-size':
        '20000',
    'python.metric.enabled':
        'false'
}

SOURCES = {
    'membership_events':
        """
        event_id STRING,
        event_time TIMESTAMP(3),
        customer_id STRING,
        country STRING,
        segment STRING,
        event_type STRING,
        plan_id STRING
        """,
    'customers_initial':
        """
        customer_id STRING,
        country STRING,
        segment STRING,
        plan_id STRING
        """
}

SINKS = {
    'membership_events_enriched':
        """
        kafka_key STRING,
        event_id STRING,
        event_time TIMESTAMP(3),
        customer_id STRING,
        country STRING,
        segment STRING,
        event_type STRING,
        plan_id STRING,
        previous_plan_id STRING,
        previous_price_local DECIMAL(12, 2),
        new_price_local DECIMAL(12, 2),
        currency STRING,
        fx_rate_to_usd DECIMAL(18, 8),
        mrr_before_usd DECIMAL(12, 2),
        mrr_after_usd DECIMAL(12, 2),
        is_correction BOOLEAN,
        processed_at TIMESTAMP(3)
        """,
    'mrr_movements':
        """
        kafka_key STRING,
        event_id STRING,
        customer_id STRING,
        country STRING,
        segment STRING,
        event_time TIMESTAMP(3),
        mrr_delta_usd DECIMAL(12, 2),
        movement_type STRING,
        is_correction BOOLEAN,
        processed_at TIMESTAMP(3)
        """
}

INSERTS = {
    'membership_events_enriched':
        """
        INSERT INTO membership_events_enriched
        SELECT customer_id, event_id, event_time, customer_id, country,
            segment, event_type, plan_id, previous_plan_id,
            CAST(previous_price_local AS DECIMAL(12, 2)),
            CAST(new_price_local AS DECIMAL(12, 2)), currency,
            CAST(fx_rate_to_usd AS DECIMAL(18, 8)),
            CAST(mrr_before_usd AS DECIMAL(12, 2)),
            CAST(mrr_after_usd AS DECIMAL(12, 2)), is_correction,
            processed_at
        FROM enriched_stream
        """,
    'mrr_movements':
        """
        INSERT INTO mrr_movements
        SELECT customer_id, event_id, customer_id, country, segment,
            event_time, CAST(mrr_delta_usd AS DECIMAL(12, 2)), movement_type,
            is_correction, processed_at
        FROM movements_stream
        """
}


def source_ddl(topic, columns):
    return f"""
    CREATE TABLE {topic} ({columns}) WITH (
        'connector' = 'kafka',
        'topic' = '{topic}',
        'properties.bootstrap.servers' = '{KAFKA}',
        'properties.group.id' = 'flink-job',
        'scan.startup.mode' = 'earliest-offset',
        'format' = 'avro-confluent',
        'avro-confluent.url' = '{REGISTRY}'
    )
    """


def sink_ddl(topic, columns):
    return f"""
    CREATE TABLE {topic} ({columns}) WITH (
        'connector' = 'kafka',
        'topic' = '{topic}',
        'properties.bootstrap.servers' = '{KAFKA}',
        'properties.transaction.timeout.ms' = '600000',
        'sink.delivery-guarantee' = 'exactly-once',
        'sink.transactional-id-prefix' = '{topic}',
        'key.format' = 'raw',
        'key.fields' = 'kafka_key',
        'value.format' = 'avro-confluent',
        'value.avro-confluent.url' = '{REGISTRY}',
        'value.fields-include' = 'EXCEPT_KEY'
    )
    """


def keyed(t_env, topic):
    table = t_env.from_path(topic)
    return t_env.to_data_stream(table).key_by(
        lambda row: zlib.crc32(row.customer_id.encode()) % BUCKETS,
        key_type=Types.INT())


def main():
    settings = Configuration()
    for key, value in SETTINGS.items():
        settings.set_string(key, value)
    env = StreamExecutionEnvironment.get_execution_environment(settings)
    t_env = StreamTableEnvironment.create(env)

    for topic, columns in SOURCES.items():
        t_env.execute_sql(source_ddl(topic, columns))
    for topic, columns in SINKS.items():
        t_env.execute_sql(sink_ddl(topic, columns))

    enriched = keyed(t_env, 'membership_events').connect(
        keyed(t_env,
              'customers_initial')).process(MembershipProcessor(DATABASE_URL),
                                            output_type=ENRICHED_TYPE)
    t_env.create_temporary_view('enriched_stream',
                                t_env.from_data_stream(enriched))
    t_env.create_temporary_view(
        'movements_stream',
        t_env.from_data_stream(enriched.get_side_output(MOVEMENTS)))

    statements = t_env.create_statement_set()
    for insert in INSERTS.values():
        statements.add_insert_sql(insert)
    statements.attach_as_datastream()
    env.execute('membership')


if __name__ == '__main__':
    main()
