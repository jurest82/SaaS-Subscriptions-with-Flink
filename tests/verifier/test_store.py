import os
from datetime import datetime
from decimal import Decimal

import psycopg
import pytest

from verifier.store import Store

DATABASE_URL = os.environ.get('DATABASE_URL',
                              'postgresql://saas:saas@postgres:5432/saas')
EVENT_TIME = datetime(2026, 1, 15, 10, 0, 0)


def row(partition, offset, delta, kind='expansion', correction=False):
    return (partition, offset, f'E{partition}-{offset}', 'C000001', 'MX',
            'pyme', EVENT_TIME, Decimal(delta), kind, correction)


@pytest.fixture(name='store')
def fixture_store():
    store = Store(DATABASE_URL, prefix='test_')
    store.drop()
    store.ensure_schema()
    yield store
    store.drop()


def test_the_summary_adds_up_every_stored_message(store):
    store.insert_batch(
        [row(0, 0, '10.50'),
         row(1, 0, '-2.25'),
         row(0, 1, '0.75', 'new')], {
             0: 2,
             1: 1
         })

    assert store.summary() == {
        'rows': 3,
        'sum': '9.00'
    }


def test_an_empty_store_sums_to_zero(store):
    assert store.summary() == {
        'rows': 0,
        'sum': '0.00'
    }


def test_a_message_read_twice_is_stored_once(store):
    store.insert_batch([row(0, 0, '10.00')], {
        0: 1
    })
    inserted = store.insert_batch(
        [row(0, 0, '10.00'), row(0, 1, '5.00')], {
            0: 2
        })

    assert inserted == 1
    assert store.summary() == {
        'rows': 2,
        'sum': '15.00'
    }


def test_the_offsets_are_saved_with_the_batch(store):
    store.insert_batch([row(0, 0, '1.00'), row(1, 0, '1.00')], {
        0: 1,
        1: 1
    })
    store.insert_batch([row(1, 1, '1.00')], {
        1: 2
    })

    assert store.next_offsets() == {
        0: 1,
        1: 2
    }


def test_a_failed_batch_leaves_neither_rows_nor_offsets(store):
    bad = row(0, 0, '1.00')[:-1] + (None, )

    with pytest.raises(psycopg.errors.NotNullViolation):
        store.insert_batch([row(0, 1, '2.00'), bad], {
            0: 2
        })

    assert store.summary()['rows'] == 0
    assert store.next_offsets() == {}


def test_folding_old_messages_keeps_the_sum_and_the_count(store):
    store.insert_batch(
        [row(0, 0, '10.00'),
         row(0, 1, '-3.50'),
         row(0, 2, '1.25')], {
             0: 3
         })
    before = store.exact_summary()
    with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
        connection.execute(
            f"UPDATE {store.movements} SET received_at = now() - interval "
            f"'2 hours' WHERE kafka_offset < 2")

    store.fold(keep_seconds=3600)

    assert store.exact_summary() == before
    assert store.summary() == before
    with psycopg.connect(DATABASE_URL) as connection:
        left = connection.execute(
            f'SELECT count(*) FROM {store.movements}').fetchone()[0]
    assert left == 1


def test_the_running_totals_match_the_exact_sum_whatever_was_inserted(store):
    store.insert_batch(
        [row(0, 0, '4.00'), row(1, 0, '-1.50')], {
            0: 1,
            1: 1
        })
    store.insert_batch([row(0, 0, '4.00'), row(0, 1, '2.25')], {
        0: 2
    })
    store.insert_batch([row(1, 1, '-0.75')], {
        1: 2
    })

    assert store.summary() == store.exact_summary() == {
        'rows': 4,
        'sum': '4.00'
    }


def test_an_existing_table_without_running_totals_is_migrated(store):
    store.insert_batch(
        [row(0, 0, '10.00'), row(0, 1, '5.50')], {
            0: 2
        })
    with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
        connection.execute(f'UPDATE {store.totals} SET all_rows = 0, '
                           'all_sum = 0')

    store.ensure_schema()

    assert store.summary() == {
        'rows': 2,
        'sum': '15.50'
    }


def test_messages_stored_after_a_fold_are_added_to_the_subtotal(store):
    store.insert_batch([row(0, 0, '10.00')], {
        0: 1
    })
    with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
        connection.execute(f"UPDATE {store.movements} SET received_at = "
                           f"now() - interval '2 hours'")
    store.fold(keep_seconds=3600)

    store.insert_batch([row(0, 1, '2.00')], {
        0: 2
    })

    assert store.summary() == {
        'rows': 2,
        'sum': '12.00'
    }


def test_clearing_empties_the_rows_the_subtotal_and_the_offsets(store):
    store.insert_batch([row(0, 0, '10.00')], {
        0: 1
    })
    with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
        connection.execute(f"UPDATE {store.movements} SET received_at = "
                           f"now() - interval '2 hours'")
    store.fold(keep_seconds=3600)
    store.insert_batch([row(0, 1, '4.00')], {
        0: 2
    })

    store.clear()

    assert store.summary() == {
        'rows': 0,
        'sum': '0.00'
    }
    assert store.next_offsets() == {}
