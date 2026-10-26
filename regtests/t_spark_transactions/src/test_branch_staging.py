#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
"""Transaction guarantees with branch-based staging.

Each test states a guarantee a user relies on and checks it only through what other
sessions can observe (rows, table refs, snapshot history) — not through how staging
is implemented. `txn_spark` runs the transaction; `other()` returns an independent
session with no transaction, i.e. a plain reader/writer of the latest committed data.
"""

import threading

import pytest

from polaris_txn_spark import PolarisTxnSparkSession

@pytest.fixture(scope="module")
def txn_spark(polaris_catalog_url, credentials, catalog_name, plugin_jar, iceberg_jar):
    """Overrides conftest's txn_spark: adds Iceberg's extensions for row-level DML."""
    with PolarisTxnSparkSession(
        polaris_catalog_url=polaris_catalog_url,
        credentials=credentials,
        catalog_name=catalog_name,
        plugin_jar=plugin_jar,
        iceberg_jar=iceberg_jar,
        extra_conf={
            "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.apache.polaris.spark.PolarisSqlExtensions",
        },
    ) as spark:
        yield spark


@pytest.fixture
def t(txn_spark, catalog_name, test_ns):
    """Fully qualified table names for the test's orders/customers tables."""
    ns = test_ns["ns"]
    return {
        "orders": f"{catalog_name}.{ns}.orders",
        "customers": f"{catalog_name}.{ns}.customers",
    }


@pytest.fixture
def other(txn_spark):
    """A session outside the transaction: sees only committed data."""
    return txn_spark.new_session


def count(session, table, where="true"):
    return session.sql(f"SELECT count(*) FROM {table} WHERE {where}").collect()[0][0]


def rows(session, table, cols):
    return sorted(tuple(r) for r in session.sql(f"SELECT {cols} FROM {table}").collect())


def refs(session, table):
    return sorted(r[0] for r in session.sql(f"SELECT name FROM {table}.refs").collect())


def snapshot_ids(session, table):
    return sorted(r[0] for r in session.sql(f"SELECT snapshot_id FROM {table}.snapshots").collect())


# ---------------------------------------------------------------------------
# Atomicity and visibility
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("isolation", ["REPEATABLE READ", "READ COMMITTED"])
def test_uncommitted_writes_are_invisible_then_all_tables_appear_at_commit(
    txn_spark, other, t, isolation
):
    reader = other()
    txn_spark.sql(f"BEGIN TRANSACTION ISOLATION LEVEL {isolation}")
    txn_spark.sql(f"INSERT INTO {t['customers']} VALUES (4, 'Dan', 'dan@example.com')")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1006, 4, 50.0, 'pending')")

    assert count(reader, t["customers"], "customer_id = 4") == 0
    assert count(reader, t["orders"], "order_id = 1006") == 0

    txn_spark.sql("COMMIT")

    assert count(reader, t["customers"], "customer_id = 4") == 1
    assert count(reader, t["orders"], "order_id = 1006") == 1


def test_conflict_aborts_the_whole_transaction_and_keeps_the_other_writers_change(
    txn_spark, other, t
):
    writer = other()
    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    count(txn_spark, t["customers"])  # establishes the transaction's read point
    writer.sql(f"INSERT INTO {t['customers']} VALUES (50, 'Other', 'other@example.com')")

    # An UPDATE rewrites existing data, so unlike an append it cannot be rebased onto the
    # concurrent commit.
    txn_spark.sql(f"UPDATE {t['customers']} SET email = 'mine@example.com' WHERE customer_id = 1")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1051, 1, 10.0, 'pending')")
    with pytest.raises(Exception):  # the commit must fail; the wording is not the contract
        txn_spark.sql("COMMIT")

    reader = other()
    assert count(reader, t["customers"], "email = 'mine@example.com'") == 0
    assert count(reader, t["orders"], "order_id = 1051") == 0  # the untouched-by-others table too
    assert count(reader, t["customers"], "customer_id = 50") == 1
    # A new transaction can start and commit normally afterwards.
    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1052, 50, 1.0, 'pending')")
    txn_spark.sql("COMMIT")
    assert count(reader, t["orders"], "order_id = 1052") == 1


def test_failed_or_rolled_back_transactions_leave_no_trace_on_the_tables(txn_spark, other, t):
    reader = other()
    refs_before = {name: refs(reader, table) for name, table in t.items()}
    rows_before = rows(reader, t["orders"], "order_id, customer_id, amount, status")

    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1099, 1, 9.0, 'pending')")
    txn_spark.sql(f"DELETE FROM {t['customers']} WHERE customer_id = 1")
    txn_spark.sql("ROLLBACK")

    assert rows(reader, t["orders"], "order_id, customer_id, amount, status") == rows_before
    assert count(reader, t["customers"]) == 3
    assert {name: refs(reader, table) for name, table in t.items()} == refs_before


def test_empty_transaction_commits_cleanly(txn_spark, other, t):
    reader = other()
    snapshots_before = snapshot_ids(reader, t["orders"])
    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    txn_spark.sql("COMMIT")
    assert snapshot_ids(reader, t["orders"]) == snapshots_before


def test_reading_a_table_inside_a_transaction_does_not_modify_it(txn_spark, other, t):
    reader = other()
    snapshots_before = snapshot_ids(reader, t["customers"])
    refs_before = refs(reader, t["customers"])

    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    count(txn_spark, t["customers"])  # read only
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1007, 1, 5.0, 'pending')")
    txn_spark.sql("COMMIT")

    assert snapshot_ids(reader, t["customers"]) == snapshots_before
    assert refs(reader, t["customers"]) == refs_before


@pytest.fixture
def empty_table(other, catalog_name, test_ns):
    """An extra table with no data (no snapshot yet), dropped afterwards."""
    fq = f"{catalog_name}.{test_ns['ns']}.events"
    session = other()
    session.sql(f"CREATE TABLE {fq} (event_id INT, kind STRING) USING iceberg")
    yield fq
    session.sql(f"DROP TABLE IF EXISTS {fq}")


@pytest.mark.parametrize("isolation", ["REPEATABLE READ", "READ COMMITTED"])
def test_first_write_into_an_empty_table_is_atomic_with_the_rest(
    txn_spark, other, t, empty_table, isolation
):
    reader = other()
    txn_spark.sql(f"BEGIN TRANSACTION ISOLATION LEVEL {isolation}")
    txn_spark.sql(f"INSERT INTO {empty_table} VALUES (1, 'signup')")
    txn_spark.sql(f"INSERT INTO {t['customers']} VALUES (4, 'Dan', 'dan@example.com')")
    assert count(txn_spark, empty_table) == 1
    assert count(reader, empty_table) == 0
    assert count(reader, t["customers"], "customer_id = 4") == 0

    txn_spark.sql("COMMIT")

    assert count(reader, empty_table) == 1
    assert count(reader, t["customers"], "customer_id = 4") == 1


def test_repeatable_read_append_into_a_table_empty_at_the_read_point_survives_a_concurrent_one(
    txn_spark, other, t, empty_table
):
    writer = other()
    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    assert count(txn_spark, empty_table) == 0  # read point: table is empty
    writer.sql(f"INSERT INTO {empty_table} VALUES (1, 'theirs')")

    txn_spark.sql(f"INSERT INTO {empty_table} VALUES (2, 'mine')")
    assert rows(txn_spark, empty_table, "event_id") == [(2,)]  # still the empty-table view + own write
    txn_spark.sql("COMMIT")  # an append: rebased onto the concurrent first write

    assert rows(other(), empty_table, "event_id") == [(1,), (2,)]


def test_a_missing_table_inside_a_transaction_is_reported_as_not_found(
    txn_spark, catalog_name, test_ns
):
    missing = f"{catalog_name}.{test_ns['ns']}.does_not_exist"
    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    count(txn_spark, f"{catalog_name}.{test_ns['ns']}.orders")  # read point established
    with pytest.raises(Exception, match="TABLE_OR_VIEW_NOT_FOUND"):
        txn_spark.sql(f"SELECT * FROM {missing}").collect()
    # ...and creating it inside the transaction is not broken by the transaction's read point.
    txn_spark.sql(f"CREATE TABLE IF NOT EXISTS {missing} (x INT) USING iceberg")
    txn_spark.sql("ROLLBACK")
    txn_spark.sql(f"DROP TABLE IF EXISTS {missing}")


# ---------------------------------------------------------------------------
# What the transaction itself sees
# ---------------------------------------------------------------------------


def test_transaction_reads_its_own_writes_across_statements(txn_spark, other, t):
    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    txn_spark.sql(f"INSERT INTO {t['customers']} VALUES (4, 'Dan', 'dan@example.com')")
    assert count(txn_spark, t["customers"], "customer_id = 4") == 1
    txn_spark.sql(f"UPDATE {t['customers']} SET name = 'Daniel' WHERE customer_id = 4")
    assert rows(txn_spark, t["customers"] + " WHERE customer_id = 4", "name") == [("Daniel",)]
    txn_spark.sql(f"DELETE FROM {t['customers']} WHERE customer_id = 1")
    assert count(txn_spark, t["customers"]) == 3  # 3 seeded + Dan - Alice
    txn_spark.sql("ROLLBACK")


def test_row_level_dml_publishes_exactly_the_transactions_result(txn_spark, other, t):
    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    txn_spark.sql(f"UPDATE {t['customers']} SET email = 'a@new.example' WHERE customer_id = 1")
    txn_spark.sql(f"DELETE FROM {t['orders']} WHERE status = 'cancelled'")
    other().sql(
        "SELECT 2 AS customer_id, 'Robert' AS name, 'bob@example.com' AS email "
        "UNION ALL SELECT 5, 'Eve', 'eve@example.com'"
    ).createOrReplaceGlobalTempView("branch_staging_src")
    txn_spark.sql(
        f"MERGE INTO {t['customers']} c USING global_temp.branch_staging_src s "
        "ON c.customer_id = s.customer_id "
        "WHEN MATCHED THEN UPDATE SET name = s.name "
        "WHEN NOT MATCHED THEN INSERT *"
    )
    txn_spark.sql(
        f"INSERT INTO {t['orders']} SELECT order_id + 1000, customer_id, amount, status "
        f"FROM {t['orders']} WHERE customer_id = 2"
    )
    txn_spark.sql("COMMIT")

    reader = other()
    assert rows(reader, t["customers"], "customer_id, name, email") == [
        (1, "Alice", "a@new.example"),
        (2, "Robert", "bob@example.com"),
        (3, "Carol", "carol@example.com"),
        (5, "Eve", "eve@example.com"),
    ]
    assert rows(reader, t["orders"], "order_id") == [
        (1001,), (1002,), (1003,), (1005,), (2002,), (2005,)
    ]


def test_repeatable_read_sees_one_snapshot_even_after_writing(txn_spark, other, t):
    writer = other()
    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    assert count(txn_spark, t["customers"]) == 3
    writer.sql(f"INSERT INTO {t['customers']} VALUES (60, 'Other', 'other@example.com')")
    assert count(txn_spark, t["customers"]) == 3  # concurrent commit not visible

    txn_spark.sql(f"INSERT INTO {t['customers']} VALUES (61, 'Mine', 'mine@example.com')")
    # Own write visible, concurrent commit still not.
    assert count(txn_spark, t["customers"], "customer_id = 61") == 1
    assert count(txn_spark, t["customers"], "customer_id = 60") == 0
    txn_spark.sql("ROLLBACK")


def test_read_committed_sees_data_committed_between_statements(txn_spark, other, t):
    writer = other()
    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED")
    assert count(txn_spark, t["customers"]) == 3
    writer.sql(f"INSERT INTO {t['customers']} VALUES (70, 'Other', 'other@example.com')")
    assert count(txn_spark, t["customers"]) == 4
    txn_spark.sql("ROLLBACK")


# ---------------------------------------------------------------------------
# Living alongside ordinary writers
# ---------------------------------------------------------------------------


def test_ordinary_writers_are_not_blocked_by_an_open_transaction(txn_spark, other, t):
    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1100, 1, 1.0, 'staged')")

    errors = []

    def plain_writer(base):
        session = other()
        for i in range(5):
            try:
                session.sql(f"INSERT INTO {t['orders']} VALUES ({base + i}, 1, 1.0, 'plain')")
            except Exception as e:  # noqa: BLE001 - collected and asserted below
                errors.append(e)

    threads = [threading.Thread(target=plain_writer, args=(b,)) for b in (2000, 3000)]
    for th in threads:
        th.start()
    # The transaction keeps staging while ordinary commits land.
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1101, 1, 1.0, 'staged')")
    for th in threads:
        th.join()

    reader = other()
    assert errors == []
    assert count(reader, t["orders"], "status = 'plain'") == 10
    assert count(reader, t["orders"], "status = 'staged'") == 0
    txn_spark.sql("ROLLBACK")


@pytest.mark.parametrize("isolation", ["REPEATABLE READ", "READ COMMITTED"])
def test_an_append_survives_a_concurrent_append(txn_spark, other, t, isolation):
    """Appends add new files and touch no existing data, so they are rebased at any level."""
    txn_spark.sql(f"BEGIN TRANSACTION ISOLATION LEVEL {isolation}")
    count(txn_spark, t["orders"])  # under REPEATABLE READ, fixes the read point before the append
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1200, 1, 1.0, 'mine')")
    other().sql(f"INSERT INTO {t['orders']} VALUES (1201, 2, 1.0, 'theirs')")
    txn_spark.sql("COMMIT")

    reader = other()
    assert count(reader, t["orders"], "order_id IN (1200, 1201)") == 2


@pytest.mark.parametrize("isolation", ["REPEATABLE READ", "READ COMMITTED"])
def test_a_rebase_keeps_both_tables_atomic(txn_spark, other, t, isolation):
    """One table needs a rebase, the other only a fast-forward: both land together."""
    txn_spark.sql(f"BEGIN TRANSACTION ISOLATION LEVEL {isolation}")
    txn_spark.sql(f"INSERT INTO {t['customers']} VALUES (60, 'Mine', 'mine@example.com')")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1210, 60, 1.0, 'mine')")
    other().sql(f"INSERT INTO {t['orders']} VALUES (1211, 2, 1.0, 'theirs')")
    reader = other()
    assert count(reader, t["customers"], "customer_id = 60") == 0
    txn_spark.sql("COMMIT")

    assert count(reader, t["customers"], "customer_id = 60") == 1
    assert count(reader, t["orders"], "order_id IN (1210, 1211)") == 2
    assert refs(reader, t["customers"]) == ["main"] and refs(reader, t["orders"]) == ["main"]


@pytest.mark.parametrize("isolation", ["REPEATABLE READ", "READ COMMITTED"])
def test_a_delete_still_aborts_on_a_concurrent_append(txn_spark, other, t, isolation):
    """Only appends are rebased: a DELETE racing a concurrent commit aborts, applying nothing."""
    before = count(other(), t["orders"])
    txn_spark.sql(f"BEGIN TRANSACTION ISOLATION LEVEL {isolation}")
    txn_spark.sql(f"INSERT INTO {t['customers']} VALUES (61, 'Mine', 'mine@example.com')")
    txn_spark.sql(f"DELETE FROM {t['orders']} WHERE status = 'completed'")
    other().sql(f"INSERT INTO {t['orders']} VALUES (1220, 2, 1.0, 'theirs')")
    with pytest.raises(Exception):  # the commit must fail; the wording is not the contract
        txn_spark.sql("COMMIT")

    reader = other()
    assert count(reader, t["orders"]) == before + 1  # only the concurrent append
    assert count(reader, t["customers"], "customer_id = 61") == 0  # the other table too


@pytest.mark.parametrize("isolation", ["REPEATABLE READ", "READ COMMITTED"])
def test_an_append_survives_a_concurrent_delete(txn_spark, other, t, isolation):
    """The append is rebased onto the delete: the deleted rows stay gone, the new row lands."""
    txn_spark.sql(f"BEGIN TRANSACTION ISOLATION LEVEL {isolation}")
    count(txn_spark, t["orders"])  # under REPEATABLE READ, fixes the read point before the delete
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1230, 1, 1.0, 'mine')")
    other().sql(f"DELETE FROM {t['orders']} WHERE status = 'completed'")
    txn_spark.sql("COMMIT")

    reader = other()
    assert count(reader, t["orders"], "status = 'completed'") == 0
    assert count(reader, t["orders"], "order_id = 1230") == 1
    assert refs(reader, t["orders"]) == ["main"]


def test_a_table_created_after_the_read_point_is_not_visible_at_it(
    txn_spark, other, t, catalog_name, test_ns
):
    """REPEATABLE READ: a table another session creates after the read point does not exist in
    the transaction (it must not fall back to the table's latest data)."""
    late = f"{catalog_name}.{test_ns['ns']}.created_after_read_point"
    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    count(txn_spark, t["orders"])  # fixes the read point
    writer = other()
    writer.sql(f"CREATE TABLE {late} (id BIGINT) USING iceberg")
    writer.sql(f"INSERT INTO {late} VALUES (1)")
    try:
        with pytest.raises(Exception, match="TABLE_OR_VIEW_NOT_FOUND"):
            txn_spark.sql(f"SELECT * FROM {late}").collect()
        assert count(other(), late) == 1  # outside the transaction it exists
    finally:
        txn_spark.sql("ROLLBACK")
        writer.sql(f"DROP TABLE IF EXISTS {late} PURGE")

