from decimal import Decimal

import psycopg


class Store:
    """Keeps every message of `mrr_movements` in PostgreSQL. A batch of
    messages and the offsets it reaches are written in one transaction, so a
    restart resumes exactly where the last transaction stopped."""

    def __init__(self, url, prefix=''):
        self.url = url
        self.movements = f'{prefix}stored_movements'
        self.totals = f'{prefix}stored_totals'
        self.offsets = f'{prefix}stored_offsets'

    def connect(self):
        return psycopg.connect(self.url)

    def ensure_schema(self):
        with self.connect() as connection:
            connection.execute(f'''
                CREATE TABLE IF NOT EXISTS {self.movements} (
                    kafka_partition integer NOT NULL,
                    kafka_offset bigint NOT NULL,
                    event_id text NOT NULL,
                    customer_id text NOT NULL,
                    country text NOT NULL,
                    segment text NOT NULL,
                    event_time timestamp NOT NULL,
                    mrr_delta_usd numeric(18, 2) NOT NULL,
                    movement_type text NOT NULL,
                    is_correction boolean NOT NULL,
                    received_at timestamptz NOT NULL DEFAULT now(),
                    PRIMARY KEY (kafka_partition, kafka_offset)
                )''')
            connection.execute(f'''
                CREATE TABLE IF NOT EXISTS {self.totals} (
                    only_row boolean PRIMARY KEY DEFAULT true CHECK (only_row),
                    all_rows bigint NOT NULL DEFAULT 0,
                    all_sum numeric(24, 2) NOT NULL DEFAULT 0,
                    folded_rows bigint NOT NULL DEFAULT 0,
                    folded_sum numeric(24, 2) NOT NULL DEFAULT 0
                )''')
            connection.execute(f'''
                ALTER TABLE {self.totals}
                    ADD COLUMN IF NOT EXISTS all_rows bigint NOT NULL DEFAULT 0,
                    ADD COLUMN IF NOT EXISTS all_sum numeric(24, 2)
                        NOT NULL DEFAULT 0''')
            connection.execute(
                f'DROP INDEX IF EXISTS {self.movements}_received_at')
            connection.execute(f'''
                INSERT INTO {self.totals} (only_row) VALUES (true)
                ON CONFLICT DO NOTHING''')
            connection.execute(f'''
                UPDATE {self.totals} SET
                    all_rows = folded_rows + (
                        SELECT count(*) FROM {self.movements}),
                    all_sum = folded_sum + (
                        SELECT coalesce(sum(mrr_delta_usd), 0)
                        FROM {self.movements})
                WHERE all_rows = 0''')
            connection.execute(f'''
                CREATE TABLE IF NOT EXISTS {self.offsets} (
                    kafka_partition integer PRIMARY KEY,
                    next_offset bigint NOT NULL
                )''')

    def next_offsets(self):
        with self.connect() as connection:
            return dict(
                connection.execute(
                    f'SELECT kafka_partition, next_offset FROM {self.offsets}').
                fetchall())

    def insert_batch(self, rows, next_offsets):
        """`rows` are tuples in the order of the table, without `received_at`.
        One statement inserts them, adds them to the running totals and
        skips the ones that were stored already. Returns the number of rows
        that were new."""
        columns = list(zip(*rows))
        with self.connect() as connection:
            inserted = connection.execute(
                f'''WITH new_rows AS (
                        INSERT INTO {self.movements} (
                            kafka_partition, kafka_offset, event_id,
                            customer_id, country, segment, event_time,
                            mrr_delta_usd, movement_type, is_correction)
                        SELECT * FROM unnest(
                            %s::int[], %s::bigint[], %s::text[], %s::text[],
                            %s::text[], %s::text[], %s::timestamp[],
                            %s::numeric[], %s::text[], %s::boolean[])
                        ON CONFLICT DO NOTHING
                        RETURNING mrr_delta_usd),
                    added AS (
                        SELECT count(*) AS rows,
                               coalesce(sum(mrr_delta_usd), 0) AS total
                        FROM new_rows)
                    UPDATE {self.totals} SET
                        all_rows = all_rows + added.rows,
                        all_sum = all_sum + added.total
                    FROM added RETURNING added.rows''',
                [list(column) for column in columns]).fetchone()[0]
            with connection.cursor() as cursor:
                for partition, offset in next_offsets.items():
                    cursor.execute(
                        f'''INSERT INTO {self.offsets}
                            (kafka_partition, next_offset) VALUES (%s, %s)
                            ON CONFLICT (kafka_partition)
                            DO UPDATE SET next_offset = EXCLUDED.next_offset''',
                        (partition, offset))
        return inserted

    def summary(self):
        """The number of messages and the sum of their deltas, from the
        running totals: it costs the same however many messages there are."""
        with self.connect() as connection:
            rows, total = connection.execute(
                f'SELECT all_rows, all_sum FROM {self.totals}').fetchone()
        return {
            'rows': int(rows),
            'sum': str(Decimal(total))
        }

    def exact_summary(self):
        """The same, but adding up the stored messages and the subtotal of
        the folded ones. It reads the whole table, so it is only asked for
        when the system is paused."""
        with self.connect() as connection:
            rows, total = connection.execute(f'''
                SELECT t.folded_rows + count(m.kafka_offset),
                       t.folded_sum + coalesce(sum(m.mrr_delta_usd), 0)
                FROM {self.totals} t
                LEFT JOIN {self.movements} m ON true
                GROUP BY t.folded_rows, t.folded_sum''').fetchone()
        return {
            'rows': int(rows),
            'sum': str(Decimal(total))
        }

    def fold(self, keep_seconds):
        """Moves the messages older than `keep_seconds` into the subtotal, so
        the table does not grow without limit. The sum does not change."""
        with self.connect() as connection:
            connection.execute(
                f'''WITH old AS (
                        DELETE FROM {self.movements}
                        WHERE received_at < now() - make_interval(secs => %s)
                        RETURNING mrr_delta_usd)
                    UPDATE {self.totals} SET
                        folded_rows = folded_rows + (SELECT count(*) FROM old),
                        folded_sum = folded_sum + (
                            SELECT coalesce(sum(mrr_delta_usd), 0) FROM old)''',
                (keep_seconds, ))

    def clear(self):
        with self.connect() as connection:
            connection.execute(f'TRUNCATE {self.movements}, {self.offsets}')
            connection.execute(
                f'UPDATE {self.totals} SET all_rows = 0, all_sum = 0, '
                'folded_rows = 0, folded_sum = 0')

    def drop(self):
        with self.connect() as connection:
            connection.execute(
                f'DROP TABLE IF EXISTS {self.movements}, {self.totals}, '
                f'{self.offsets}')
