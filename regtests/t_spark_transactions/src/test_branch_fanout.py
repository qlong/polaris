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
"""Fan-out (subtransaction) guarantees with branch staging, the default.

Model: every BEGIN SUBTRANSACTION is a fresh attempt from the transaction's snapshot, on its own
branch; the first attempt to commit is the subtransaction's result; the parent COMMIT publishes
every subtransaction's result at once. At most one subtransaction owns a table.

Each test checks only what sessions can observe (rows, errors, table refs).
"""

import re

import pytest


def count(session, table, where="true"):
    return session.sql(f"SELECT count(*) FROM {table} WHERE {where}").collect()[0][0]


def ids(session, table, col):
    return sorted(r[0] for r in session.sql(f"SELECT {col} FROM {table}").collect())


def refs(session, table):
    return sorted(r[0] for r in session.sql(f"SELECT name FROM {table}.refs").collect())


def create_subtxn(coordinator, tables):
    status = coordinator.sql(f"CREATE SUBTRANSACTION FOR {tables}").collect()[0]["status"]
    m = re.search(r"subtxn_id=(\d+),\s*subtxn_token=([^,\s]+)", status)
    assert m, f"cannot parse subtransaction from: {status!r}"
    return int(m.group(1)), m.group(2)


def begin_worker(session, table, subtxn):
    session.sql(
        f"BEGIN SUBTRANSACTION {table} SUBTXN_ID={subtxn[0]}, SUBTXN_TOKEN='{subtxn[1]}'"
    )


@pytest.fixture
def t(catalog_name, test_ns):
    ns = test_ns["ns"]
    return {
        "ns": ns,
        "orders": f"{catalog_name}.{ns}.orders",
        "customers": f"{catalog_name}.{ns}.customers",
    }


def test_workers_write_in_parallel_and_appear_together_at_parent_commit(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    s_cust = create_subtxn(txn_spark, f"{t['ns']}.customers")
    s_ord = create_subtxn(txn_spark, f"{t['ns']}.orders")

    worker_a, worker_b = txn_spark.new_session(), txn_spark.new_session()
    begin_worker(worker_a, f"{t['ns']}.customers", s_cust)
    begin_worker(worker_b, f"{t['ns']}.orders", s_ord)
    worker_a.sql(f"INSERT INTO {t['customers']} VALUES (4, 'Dan', 'dan@example.com')")
    worker_b.sql(f"INSERT INTO {t['orders']} VALUES (1006, 4, 50.0, 'pending')")
    assert count(worker_a, t["customers"], "customer_id = 4") == 1  # reads its own write
    worker_a.sql("COMMIT SUBTRANSACTION")
    worker_b.sql("COMMIT SUBTRANSACTION")

    assert count(reader, t["customers"], "customer_id = 4") == 0
    assert count(reader, t["orders"], "order_id = 1006") == 0
    txn_spark.sql("COMMIT")
    assert count(reader, t["customers"], "customer_id = 4") == 1
    assert count(reader, t["orders"], "order_id = 1006") == 1
    assert refs(reader, t["customers"]) == ["main"] and refs(reader, t["orders"]) == ["main"]


def test_retry_replaces_the_failed_attempt_and_leaves_other_subtransactions_alone(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    s_cust = create_subtxn(txn_spark, f"{t['ns']}.customers")
    s_ord = create_subtxn(txn_spark, f"{t['ns']}.orders")

    done = txn_spark.new_session()  # another subtransaction, already committed
    begin_worker(done, f"{t['ns']}.orders", s_ord)
    done.sql(f"INSERT INTO {t['orders']} VALUES (1007, 1, 7.0, 'pending')")
    done.sql("COMMIT SUBTRANSACTION")

    failed = txn_spark.new_session()  # first attempt writes, then rolls back
    begin_worker(failed, f"{t['ns']}.customers", s_cust)
    failed.sql(f"INSERT INTO {t['customers']} VALUES (90, 'First', 'first@example.com')")
    failed.sql("ROLLBACK SUBTRANSACTION")

    retry = txn_spark.new_session()  # the retry starts again from the transaction's snapshot
    begin_worker(retry, f"{t['ns']}.customers", s_cust)
    assert count(retry, t["customers"], "customer_id = 90") == 0
    retry.sql(f"INSERT INTO {t['customers']} VALUES (91, 'Retry', 'retry@example.com')")
    retry.sql("COMMIT SUBTRANSACTION")

    txn_spark.sql("COMMIT")
    assert ids(reader, t["customers"], "customer_id") == [1, 2, 3, 91]
    assert count(reader, t["orders"], "order_id = 1007") == 1


def test_a_crashed_attempt_is_simply_superseded_by_the_next_one(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    s_cust = create_subtxn(txn_spark, f"{t['ns']}.customers")

    crashed = txn_spark.new_session()  # writes, never commits or rolls back
    begin_worker(crashed, f"{t['ns']}.customers", s_cust)
    crashed.sql(f"INSERT INTO {t['customers']} VALUES (80, 'Crashed', 'c@example.com')")

    retry = txn_spark.new_session()
    begin_worker(retry, f"{t['ns']}.customers", s_cust)
    retry.sql(f"INSERT INTO {t['customers']} VALUES (81, 'Retry', 'r@example.com')")
    retry.sql("COMMIT SUBTRANSACTION")

    txn_spark.sql("COMMIT")
    assert ids(reader, t["customers"], "customer_id") == [1, 2, 3, 81]


def test_two_concurrent_attempts_produce_exactly_one_result(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    s_cust = create_subtxn(txn_spark, f"{t['ns']}.customers")

    first, second = txn_spark.new_session(), txn_spark.new_session()
    begin_worker(first, f"{t['ns']}.customers", s_cust)
    begin_worker(second, f"{t['ns']}.customers", s_cust)
    first.sql(f"INSERT INTO {t['customers']} VALUES (70, 'First', 'f@example.com')")
    second.sql(f"INSERT INTO {t['customers']} VALUES (71, 'Second', 's@example.com')")
    first.sql("COMMIT SUBTRANSACTION")
    with pytest.raises(Exception):  # the later attempt loses
        second.sql("COMMIT SUBTRANSACTION")

    txn_spark.sql("COMMIT")
    assert ids(reader, t["customers"], "customer_id") == [1, 2, 3, 70]
    assert refs(reader, t["customers"]) == ["main"]


def test_a_write_to_a_committed_attempt_makes_the_parent_commit_fail(txn_spark, catalog_name, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    s_cust = create_subtxn(txn_spark, f"{t['ns']}.customers")
    s_ord = create_subtxn(txn_spark, f"{t['ns']}.orders")
    worker = txn_spark.new_session()
    begin_worker(worker, f"{t['ns']}.customers", s_cust)
    branch = worker.conf.get(f"spark.sql.catalog.{catalog_name}.active_worker_branch")
    worker.sql(f"INSERT INTO {t['customers']} VALUES (60, 'Mine', 'm@example.com')")
    worker.sql("COMMIT SUBTRANSACTION")
    other = txn_spark.new_session()
    begin_worker(other, f"{t['ns']}.orders", s_ord)
    other.sql(f"INSERT INTO {t['orders']} VALUES (1060, 60, 6.0, 'pending')")
    other.sql("COMMIT SUBTRANSACTION")

    # Someone writes to the committed attempt's branch afterwards.
    reader.sql(
        f"INSERT INTO {t['customers']}.branch_{branch} VALUES (61, 'Late', 'l@example.com')"
    )
    with pytest.raises(Exception):
        txn_spark.sql("COMMIT")
    assert count(reader, t["customers"], "customer_id IN (60, 61)") == 0
    assert count(reader, t["orders"], "order_id = 1060") == 0  # all or nothing


def test_a_table_cannot_be_owned_by_two_subtransactions(txn_spark, t):
    txn_spark.sql("BEGIN TRANSACTION")
    create_subtxn(txn_spark, f"{t['ns']}.customers")
    with pytest.raises(Exception, match="(?i)already owned"):
        create_subtxn(txn_spark, f"{t['ns']}.customers")
    txn_spark.sql("ROLLBACK")


def test_the_coordinator_cannot_write_a_table_directly(txn_spark, t):
    txn_spark.sql("BEGIN TRANSACTION")
    create_subtxn(txn_spark, f"{t['ns']}.customers")
    with pytest.raises(Exception, match="(?i)subtransaction"):
        txn_spark.sql(f"INSERT INTO {t['orders']} VALUES (1099, 1, 1.0, 'pending')")
    txn_spark.sql("ROLLBACK")


def test_an_open_subtransaction_blocks_the_parent_commit_until_it_finishes(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    s_cust = create_subtxn(txn_spark, f"{t['ns']}.customers")
    worker = txn_spark.new_session()
    begin_worker(worker, f"{t['ns']}.customers", s_cust)
    worker.sql(f"INSERT INTO {t['customers']} VALUES (50, 'Late', 'l@example.com')")

    with pytest.raises(Exception, match="IN_PROGRESS"):
        txn_spark.sql("COMMIT")
    assert count(reader, t["customers"], "customer_id = 50") == 0

    worker.sql("COMMIT SUBTRANSACTION")
    txn_spark.sql("COMMIT")
    assert count(reader, t["customers"], "customer_id = 50") == 1


def test_an_aborted_subtransaction_stays_aborted_and_is_skipped(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    s_cust = create_subtxn(txn_spark, f"{t['ns']}.customers")
    s_ord = create_subtxn(txn_spark, f"{t['ns']}.orders")
    quitter = txn_spark.new_session()
    begin_worker(quitter, f"{t['ns']}.customers", s_cust)
    quitter.sql(f"INSERT INTO {t['customers']} VALUES (40, 'Gone', 'g@example.com')")
    quitter.sql("ABORT SUBTRANSACTION")
    with pytest.raises(Exception):  # no new attempt can start
        begin_worker(txn_spark.new_session(), f"{t['ns']}.customers", s_cust)

    worker = txn_spark.new_session()
    begin_worker(worker, f"{t['ns']}.orders", s_ord)
    worker.sql(f"INSERT INTO {t['orders']} VALUES (1040, 1, 4.0, 'pending')")
    worker.sql("COMMIT SUBTRANSACTION")
    txn_spark.sql("COMMIT")
    assert count(reader, t["customers"], "customer_id = 40") == 0
    assert count(reader, t["orders"], "order_id = 1040") == 1
    assert refs(reader, t["customers"]) == ["main"]


def test_one_subtransaction_over_two_tables_is_one_unit(txn_spark, t):
    reader = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION")
    both = create_subtxn(txn_spark, f"{t['ns']}.customers, {t['ns']}.orders")
    first = txn_spark.new_session()
    begin_worker(first, f"{t['ns']}.customers", both)
    first.sql(f"INSERT INTO {t['customers']} VALUES (30, 'One', 'o@example.com')")
    first.sql(f"INSERT INTO {t['orders']} VALUES (1030, 30, 3.0, 'pending')")
    first.sql("ROLLBACK SUBTRANSACTION")  # both tables' work discarded together

    retry = txn_spark.new_session()
    begin_worker(retry, f"{t['ns']}.customers", both)
    retry.sql(f"INSERT INTO {t['orders']} VALUES (1031, 1, 3.0, 'pending')")
    retry.sql("COMMIT SUBTRANSACTION")
    txn_spark.sql("COMMIT")
    assert count(reader, t["customers"], "customer_id = 30") == 0
    assert ids(reader, t["orders"] + " WHERE order_id >= 1030", "order_id") == [1031]


def test_a_worker_reads_other_tables_at_the_transactions_snapshot(txn_spark, t):
    outsider = txn_spark.new_session()
    txn_spark.sql("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    s_ord = create_subtxn(txn_spark, f"{t['ns']}.orders")  # pins the snapshot
    outsider.sql(f"INSERT INTO {t['customers']} VALUES (20, 'Later', 'later@example.com')")

    worker = txn_spark.new_session()
    begin_worker(worker, f"{t['ns']}.orders", s_ord)
    assert count(worker, t["customers"], "customer_id = 20") == 0
    worker.sql("ROLLBACK SUBTRANSACTION")
    txn_spark.sql("ROLLBACK")


@pytest.mark.parametrize("isolation", ["REPEATABLE READ", "READ COMMITTED"])
def test_worker_appends_survive_a_concurrent_append(txn_spark, t, isolation):
    """The parent COMMIT rebases a worker's appends onto a concurrent commit, at any level."""
    reader = txn_spark.new_session()
    txn_spark.sql(f"BEGIN TRANSACTION ISOLATION LEVEL {isolation}")
    s_ord = create_subtxn(txn_spark, f"{t['ns']}.orders")
    worker = txn_spark.new_session()
    begin_worker(worker, f"{t['ns']}.orders", s_ord)
    worker.sql(f"INSERT INTO {t['orders']} VALUES (1300, 1, 1.0, 'mine')")
    worker.sql("COMMIT SUBTRANSACTION")
    txn_spark.new_session().sql(f"INSERT INTO {t['orders']} VALUES (1301, 2, 1.0, 'theirs')")

    txn_spark.sql("COMMIT")

    assert ids(reader, t["orders"], "order_id").count(1300) == 1
    assert count(reader, t["orders"], "order_id IN (1300, 1301)") == 2
    assert refs(reader, t["orders"]) == ["main"]


def test_a_worker_append_with_a_delete_on_a_moved_table_aborts_the_whole_commit(txn_spark, t):
    """Only appends are rebased: a worker that also deleted makes the parent COMMIT fail, with
    nothing applied to any table."""
    reader = txn_spark.new_session()
    before = ids(reader, t["orders"], "order_id")
    txn_spark.sql("BEGIN TRANSACTION")
    s_ord = create_subtxn(txn_spark, f"{t['ns']}.orders")
    s_cust = create_subtxn(txn_spark, f"{t['ns']}.customers")
    worker_o, worker_c = txn_spark.new_session(), txn_spark.new_session()
    begin_worker(worker_o, f"{t['ns']}.orders", s_ord)
    worker_o.sql(f"INSERT INTO {t['orders']} VALUES (1310, 1, 1.0, 'mine')")
    worker_o.sql(f"DELETE FROM {t['orders']} WHERE status = 'completed'")
    worker_o.sql("COMMIT SUBTRANSACTION")
    begin_worker(worker_c, f"{t['ns']}.customers", s_cust)
    worker_c.sql(f"INSERT INTO {t['customers']} VALUES (31, 'Mine', 'mine@example.com')")
    worker_c.sql("COMMIT SUBTRANSACTION")
    txn_spark.new_session().sql(f"INSERT INTO {t['orders']} VALUES (1311, 2, 1.0, 'theirs')")

    with pytest.raises(Exception):  # the commit must fail; the wording is not the contract
        txn_spark.sql("COMMIT")

    assert ids(reader, t["orders"], "order_id") == sorted(before + [1311])  # only the concurrent row
    assert count(reader, t["customers"], "customer_id = 31") == 0  # the other table too
    assert refs(reader, t["orders"]) == ["main"] and refs(reader, t["customers"]) == ["main"]

