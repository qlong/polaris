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
"""Savepoints: SAVEPOINT / ROLLBACK TO [SAVEPOINT] / RELEASE [SAVEPOINT].

A savepoint is the transaction's branch heads at that point; ROLLBACK TO moves the branches back
in one atomic commit, with no server call. In a single-session transaction a table first written
after the savepoint drops out of the transaction. In a fan-out transaction savepoints belong to a
worker's attempt; the coordinator writes no data and cannot take them.

Each test checks only what sessions can observe (rows, errors, table refs).
"""

import re

import pytest

from polaris_txn_spark import PolarisTxnSparkSession

ISOLATIONS = ["REPEATABLE READ", "READ COMMITTED"]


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
def t(catalog_name, test_ns):
    ns = test_ns["ns"]
    return {
        "ns": ns,
        "orders": f"{catalog_name}.{ns}.orders",
        "customers": f"{catalog_name}.{ns}.customers",
    }


def count(session, table, where="true"):
    return session.sql(f"SELECT count(*) FROM {table} WHERE {where}").collect()[0][0]


def refs(session, table):
    return sorted(r[0] for r in session.sql(f"SELECT name FROM {table}.refs").collect())


def create_subtxn(coordinator, tables):
    status = coordinator.sql(f"CREATE SUBTRANSACTION FOR {tables}").collect()[0]["status"]
    m = re.search(r"subtxn_id=(\d+),\s*subtxn_token=([^,\s]+)", status)
    assert m, f"cannot parse subtransaction from: {status!r}"
    return int(m.group(1)), m.group(2)


def begin_worker(session, tables, subtxn):
    session.sql(
        f"BEGIN SUBTRANSACTION {tables} SUBTXN_ID={subtxn[0]}, SUBTXN_TOKEN='{subtxn[1]}'"
    )


# ---------------------------------------------------------------------------
# Single-session transaction
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("isolation", ISOLATIONS)
def test_rollback_to_savepoint_undoes_later_writes_in_every_table(txn_spark, t, isolation):
    reader = txn_spark.new_session()
    txn_spark.sql(f"BEGIN TRANSACTION ISOLATION LEVEL {isolation}")
    txn_spark.sql(f"INSERT INTO {t['customers']} VALUES (70, 'Kept', 'kept@example.com')")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1700, 70, 1.0, 'kept')")
    txn_spark.sql("SAVEPOINT before_more")
    txn_spark.sql(f"INSERT INTO {t['customers']} VALUES (71, 'Undone', 'undone@example.com')")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1701, 71, 1.0, 'undone')")

    txn_spark.sql("ROLLBACK TO SAVEPOINT before_more")

    # The transaction reads its own state as of the savepoint.
    assert count(txn_spark, t["customers"], "customer_id IN (70, 71)") == 1
    assert count(txn_spark, t["orders"], "order_id IN (1700, 1701)") == 1
    assert count(reader, t["customers"], "customer_id = 70") == 0  # still uncommitted
    txn_spark.sql("COMMIT")
    assert count(reader, t["customers"], "customer_id IN (70, 71)") == 1
    assert count(reader, t["orders"], "order_id = 1700") == 1
    assert count(reader, t["orders"], "order_id = 1701") == 0


def test_a_table_first_written_after_the_savepoint_drops_out_of_the_transaction(txn_spark, t):
    reader = txn_spark.new_session()
    before = count(reader, t["customers"])
    txn_spark.sql("BEGIN TRANSACTION")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1710, 1, 1.0, 'kept')")
    txn_spark.sql("SAVEPOINT s1")
    txn_spark.sql(f"INSERT INTO {t['customers']} VALUES (72, 'Undone', 'undone@example.com')")

    txn_spark.sql("ROLLBACK TO s1")

    assert refs(reader, t["customers"]) == ["main"]  # its staging branch is gone
    txn_spark.sql("COMMIT")
    assert count(reader, t["customers"]) == before
    assert count(reader, t["orders"], "order_id = 1710") == 1


def test_row_level_changes_after_a_savepoint_are_undone(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    txn_spark.sql(f"UPDATE {t['orders']} SET status = 'kept' WHERE order_id = 1001")
    txn_spark.sql("SAVEPOINT s1")
    txn_spark.sql(f"DELETE FROM {t['orders']} WHERE order_id = 1002")
    txn_spark.sql(f"UPDATE {t['orders']} SET status = 'undone' WHERE order_id = 1003")

    txn_spark.sql("ROLLBACK TO SAVEPOINT s1")
    txn_spark.sql("COMMIT")

    assert count(reader, t["orders"], "order_id = 1001 AND status = 'kept'") == 1
    assert count(reader, t["orders"], "order_id = 1002") == 1
    assert count(reader, t["orders"], "status = 'undone'") == 0


def test_writes_after_rollback_to_are_committed(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1720, 1, 1.0, 'first')")
    txn_spark.sql("SAVEPOINT s1")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1721, 1, 1.0, 'undone')")
    txn_spark.sql("ROLLBACK TO SAVEPOINT s1")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1722, 1, 1.0, 'second')")
    txn_spark.sql(f"INSERT INTO {t['customers']} VALUES (73, 'New', 'new@example.com')")

    txn_spark.sql("COMMIT")

    assert sorted(
        r[0] for r in reader.sql(
            f"SELECT order_id FROM {t['orders']} WHERE order_id BETWEEN 1720 AND 1722"
        ).collect()
    ) == [1720, 1722]
    assert count(reader, t["customers"], "customer_id = 73") == 1


def test_nested_savepoints_and_release(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1730, 1, 1.0, 'a')")
    txn_spark.sql("SAVEPOINT s1")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1731, 1, 1.0, 'b')")
    txn_spark.sql("SAVEPOINT s2")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1732, 1, 1.0, 'c')")

    txn_spark.sql("ROLLBACK TO SAVEPOINT s2")  # undoes c; s1 and s2 remain
    assert count(txn_spark, t["orders"], "order_id BETWEEN 1730 AND 1732") == 2
    txn_spark.sql("RELEASE SAVEPOINT s2")  # forgets s2, keeps b
    with pytest.raises(Exception, match="(?i)savepoint not found"):
        txn_spark.sql("ROLLBACK TO SAVEPOINT s2")
    txn_spark.sql("ROLLBACK TO SAVEPOINT s1")  # undoes b
    txn_spark.sql("COMMIT")

    assert count(reader, t["orders"], "order_id BETWEEN 1730 AND 1732") == 1
    assert count(reader, t["orders"], "order_id = 1730") == 1


def test_rollback_after_a_savepoint_discards_everything(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1740, 1, 1.0, 'a')")
    txn_spark.sql("SAVEPOINT s1")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1741, 1, 1.0, 'b')")

    txn_spark.sql("ROLLBACK")

    assert count(reader, t["orders"], "order_id IN (1740, 1741)") == 0
    assert refs(reader, t["orders"]) == ["main"]


def test_savepoint_errors_leave_the_transaction_usable(txn_spark, t):
    with pytest.raises(Exception, match="(?i)read-write transaction"):
        txn_spark.sql("SAVEPOINT s1")  # no transaction

    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1750, 1, 1.0, 'a')")
    with pytest.raises(Exception, match="(?i)savepoint not found"):
        txn_spark.sql("ROLLBACK TO SAVEPOINT nope")
    txn_spark.sql("COMMIT")

    assert count(reader, t["orders"], "order_id = 1750") == 1


# ---------------------------------------------------------------------------
# Fan-out: savepoints inside a worker's attempt
# ---------------------------------------------------------------------------


def test_a_worker_rolls_back_to_a_savepoint_and_publishes_what_it_kept(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    subtxn = create_subtxn(txn_spark, f"{t['ns']}.orders, {t['ns']}.customers")
    worker = txn_spark.new_session()
    begin_worker(worker, f"{t['ns']}.orders, {t['ns']}.customers", subtxn)
    worker.sql(f"INSERT INTO {t['orders']} VALUES (1760, 1, 1.0, 'kept')")
    worker.sql("SAVEPOINT s1")
    worker.sql(f"INSERT INTO {t['orders']} VALUES (1761, 1, 1.0, 'undone')")
    worker.sql(f"INSERT INTO {t['customers']} VALUES (76, 'Undone', 'undone@example.com')")

    worker.sql("ROLLBACK TO SAVEPOINT s1")

    assert count(worker, t["orders"], "order_id IN (1760, 1761)") == 1  # reads its own state
    assert count(worker, t["customers"], "customer_id = 76") == 0
    worker.sql("COMMIT SUBTRANSACTION")
    txn_spark.sql("COMMIT")
    assert count(reader, t["orders"], "order_id = 1760") == 1
    assert count(reader, t["orders"], "order_id = 1761") == 0
    assert count(reader, t["customers"], "customer_id = 76") == 0
    assert refs(reader, t["orders"]) == ["main"] and refs(reader, t["customers"]) == ["main"]


def test_a_retried_attempt_starts_without_the_previous_attempts_savepoints(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    subtxn = create_subtxn(txn_spark, f"{t['ns']}.orders")
    first = txn_spark.new_session()
    begin_worker(first, f"{t['ns']}.orders", subtxn)
    first.sql(f"INSERT INTO {t['orders']} VALUES (1770, 1, 1.0, 'abandoned')")
    first.sql("SAVEPOINT s1")
    first.sql("ROLLBACK SUBTRANSACTION")

    retry = txn_spark.new_session()
    begin_worker(retry, f"{t['ns']}.orders", subtxn)
    with pytest.raises(Exception, match="(?i)savepoint not found"):
        retry.sql("ROLLBACK TO SAVEPOINT s1")
    retry.sql(f"INSERT INTO {t['orders']} VALUES (1771, 1, 1.0, 'retried')")
    retry.sql("COMMIT SUBTRANSACTION")
    txn_spark.sql("COMMIT")

    assert count(reader, t["orders"], "order_id = 1770") == 0
    assert count(reader, t["orders"], "order_id = 1771") == 1


def test_the_coordinator_of_a_fan_out_transaction_cannot_take_savepoints(txn_spark, t):
    txn_spark.sql("BEGIN TRANSACTION")
    create_subtxn(txn_spark, f"{t['ns']}.orders")
    try:
        with pytest.raises(Exception, match="(?i)worker session"):
            txn_spark.sql("SAVEPOINT s1")
    finally:
        txn_spark.sql("ROLLBACK")
