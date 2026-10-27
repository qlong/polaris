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

"""Transaction and subtransaction REST API tests.

These tests exercise the server's HTTP routing, request/response shapes, auth
token enforcement, and state-machine transitions — without writing any data. A
subtransaction attempt is committed by creating its branch at the table's base
snapshot (an empty attempt). End-to-end correctness (actual data committed
atomically) is covered by regtests/t_spark_transactions/.

Layout:
  TestTransactionLifecycle     — begin, get, abort, isolation modes, table reads
  TestSubtransactionLifecycle  — create, get, attempt, commit, abort, token enforcement
"""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _begin(client, isolation="REPEATABLE_READ", lease=300) -> dict:
    """Begin a transaction and return the parsed response dict."""
    resp = client.post("/transactions", {"isolation": isolation, "lease_seconds": lease})
    resp.raise_for_status()
    return resp.json()


def _create_subtxn(client, txn: dict, ns: str, table: str) -> dict:
    """Create a subtransaction for ns.table and return the parsed response dict."""
    resp = client.post(
        f"/transactions/{txn['txn_id']}/subtransactions",
        {"table_identifier": f"{ns}.{table}", "lease_seconds": 60},
        extra_headers={"X-Txn-Token": txn["txn_token"]},
    )
    resp.raise_for_status()
    return resp.json()


def _start_attempt(client, txn: dict, subtxn: dict) -> dict:
    """Start a fresh attempt at a subtransaction; returns {subtxn_id, attempt, branch}."""
    resp = client.post(
        f"/transactions/{txn['txn_id']}/subtransactions/{subtxn['subtxn_id']}/attempts",
        extra_headers={"X-Subtxn-Token": subtxn["subtxn_token"]},
    )
    resp.raise_for_status()
    return resp.json()


def _start_attempt_status(client, txn: dict, subtxn: dict) -> int:
    """Status code of starting an attempt (for asserting that a start is refused)."""
    return client.post(
        f"/transactions/{txn['txn_id']}/subtransactions/{subtxn['subtxn_id']}/attempts",
        extra_headers={"X-Subtxn-Token": subtxn["subtxn_token"]},
    ).status_code


def _create_branch(client, ns: str, subtxn: dict, attempt: dict) -> None:
    """Create the attempt's branch at each operation's base snapshot, as a worker does."""
    for op in subtxn["operations"]:
        table = op["table_uuid"].split(".")[-1]
        resp = client.iceberg_post(
            f"/namespaces/{ns}/tables/{table}",
            {
                "requirements": [],
                "updates": [{
                    "action": "set-snapshot-ref",
                    "ref-name": attempt["branch"],
                    "type": "branch",
                    "snapshot-id": op["base_snapshot_id"],
                }],
            },
        )
        resp.raise_for_status()


def _commit_attempt(client, txn: dict, subtxn: dict, attempt: dict):
    """Commit one attempt of a subtransaction; returns the raw response."""
    return client.post(
        f"/transactions/{txn['txn_id']}/subtransactions/{subtxn['subtxn_id']}/commit",
        extra_headers={
            "X-Subtxn-Token": subtxn["subtxn_token"],
            "X-Subtxn-Attempt": str(attempt["attempt"]),
        },
    )


def _run_empty_attempt(client, txn: dict, ns: str, subtxn: dict):
    """Start an attempt, create its branch, and commit it; returns the commit response."""
    attempt = _start_attempt(client, txn, subtxn)
    _create_branch(client, ns, subtxn, attempt)
    return _commit_attempt(client, txn, subtxn, attempt)


def _abort_txn(client, txn: dict) -> None:
    """Best-effort transaction abort (ignores errors)."""
    try:
        client.post(
            f"/transactions/{txn['txn_id']}/abort",
            extra_headers={"X-Txn-Token": txn["txn_token"]},
        )
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Tests: transaction lifecycle
# ---------------------------------------------------------------------------

class TestTransactionLifecycle:
    """begin / get / abort — isolation modes — table reads."""

    def test_begin_repeatable_read_returns_snapshot_id(self, client):
        """REPEATABLE_READ transactions must include txn_snapshot_id in the response."""
        txn = _begin(client, "REPEATABLE_READ")
        try:
            assert txn["txn_id"] > 0
            assert txn["txn_token"], "txn_token must be non-empty"
            assert txn["txn_snapshot_id"] is not None, (
                "REPEATABLE_READ should set txn_snapshot_id"
            )
        finally:
            _abort_txn(client, txn)

    def test_begin_read_committed_no_snapshot_id(self, client):
        """READ_COMMITTED transactions must NOT set txn_snapshot_id."""
        txn = _begin(client, "READ_COMMITTED")
        try:
            assert txn["txn_id"] > 0
            assert txn.get("txn_snapshot_id") is None, (
                "READ_COMMITTED should not set txn_snapshot_id"
            )
        finally:
            _abort_txn(client, txn)

    def test_successive_transactions_get_distinct_ids(self, client):
        """Each beginTransaction call returns a unique txn_id."""
        t1 = _begin(client)
        t2 = _begin(client)
        try:
            assert t1["txn_id"] != t2["txn_id"]
        finally:
            _abort_txn(client, t1)
            _abort_txn(client, t2)

    def test_get_transaction_returns_txn_id(self, client, txn):
        """GET /transactions/{id} returns a body that includes the txn_id."""
        resp = client.get(f"/transactions/{txn['txn_id']}")
        assert resp.status_code == 200
        assert resp.json()["txn_id"] == txn["txn_id"]

    def test_abort_transaction_returns_204(self, client):
        """POST /transactions/{id}/abort with valid X-Txn-Token returns 204."""
        txn = _begin(client)
        resp = client.post(
            f"/transactions/{txn['txn_id']}/abort",
            extra_headers={"X-Txn-Token": txn["txn_token"]},
        )
        assert resp.status_code == 204

    def test_abort_wrong_token_rejected(self, client, txn):
        """abort with an invalid X-Txn-Token must be rejected (401 or 403)."""
        resp = client.post(
            f"/transactions/{txn['txn_id']}/abort",
            extra_headers={"X-Txn-Token": "not-a-real-token"},
        )
        assert resp.status_code in (401, 403), (
            f"Expected 401/403, got {resp.status_code}: {resp.text}"
        )

    def test_load_table_at_txn_snapshot_handle(self, client, txn, namespace, table_orders):
        """loadTable with the txn's opaque txn_snapshot handle returns metadata-location.

        The write-linked transaction keeps its numeric txn_snapshot_id (for write_floor /
        revocation) but also exports the uniform string ``txn_snapshot``
        handle — the same read wire standalone snapshots use. loadTable takes only the
        string param now; the numeric id is not a query parameter.
        """
        handle = txn["txn_snapshot"]
        assert handle, "REPEATABLE_READ txn must export a non-empty txn_snapshot handle"
        resp = client.iceberg_get(
            f"/namespaces/{namespace}/tables/{table_orders}",
            params={"txn_snapshot": handle},
        )
        assert resp.status_code == 200
        assert resp.json().get("metadata-location"), "metadata-location must be non-empty"

    def test_commit_no_subtransactions(self, client, txn):
        """A transaction with no subtransactions has nothing to publish and just commits."""
        resp = client.post(
            f"/transactions/{txn['txn_id']}/commit",
            extra_headers={"X-Txn-Token": txn["txn_token"]},
        )
        assert resp.status_code == 204, (
            f"Unexpected status from empty commit: {resp.status_code} {resp.text}"
        )


# ---------------------------------------------------------------------------
# Tests: subtransaction lifecycle
# ---------------------------------------------------------------------------

class TestSubtransactionLifecycle:
    """create / get / attempt / commit / abort — token enforcement."""

    def test_create_returns_required_fields(self, client, txn, namespace, table_orders):
        """POST /transactions/{id}/subtransactions returns subtxn_id, token, and one operation
        per table carrying the table's base snapshot."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        assert subtxn["subtxn_id"] > 0
        assert subtxn["subtxn_token"], "subtxn_token must be non-empty"
        [op] = subtxn["operations"]
        assert op["table_uuid"].endswith(table_orders)
        assert op["base_snapshot_id"], "a seeded table must have a base snapshot"

    def test_get_subtransaction_returns_parent_txn_id(self, client, txn, namespace, table_orders):
        """GET /transactions/subtransactions/{subtxn-id} returns the parent txn_id."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        resp = client.get(
            f"/transactions/subtransactions/{subtxn['subtxn_id']}",
            extra_headers={"X-Subtxn-Token": subtxn["subtxn_token"]},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["parent_txn_id"] == txn["txn_id"]

    def test_get_subtransaction_returns_its_operations(self, client, txn, namespace, table_orders):
        """GET subtransaction returns the same operations as create, so a worker can hydrate."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        resp = client.get(
            f"/transactions/subtransactions/{subtxn['subtxn_id']}",
            extra_headers={"X-Subtxn-Token": subtxn["subtxn_token"]},
        )
        assert resp.status_code == 200
        got = [(op["table_uuid"], op["base_snapshot_id"]) for op in resp.json()["operations"]]
        assert got == [(op["table_uuid"], op["base_snapshot_id"]) for op in subtxn["operations"]]

    def test_a_table_belongs_to_one_subtransaction(self, client, txn, namespace, table_orders):
        """A second subtransaction on a table already owned in this transaction is a 409."""
        _create_subtxn(client, txn, namespace, table_orders)
        resp = client.post(
            f"/transactions/{txn['txn_id']}/subtransactions",
            {"table_identifier": f"{namespace}.{table_orders}", "lease_seconds": 60},
            extra_headers={"X-Txn-Token": txn["txn_token"]},
        )
        assert resp.status_code == 409, f"{resp.status_code}: {resp.text}"

    def test_each_attempt_gets_its_own_branch(self, client, txn, namespace, table_orders):
        """Every attempt at a subtransaction writes to a distinct branch."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        first = _start_attempt(client, txn, subtxn)
        second = _start_attempt(client, txn, subtxn)
        assert second["attempt"] > first["attempt"]
        assert first["branch"] and second["branch"] != first["branch"]

    def test_abort_subtransaction_returns_204(self, client, txn, namespace, table_orders):
        """POST /subtransactions/{id}/abort with valid X-Subtxn-Token returns 204."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        resp = client.post(
            f"/transactions/{txn['txn_id']}/subtransactions/{subtxn['subtxn_id']}/abort",
            extra_headers={"X-Subtxn-Token": subtxn["subtxn_token"]},
        )
        assert resp.status_code == 204

    def test_abort_subtxn_wrong_token_rejected(self, client, txn, namespace, table_orders):
        """abort subtransaction with wrong token must be rejected (401 or 403)."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        resp = client.post(
            f"/transactions/{txn['txn_id']}/subtransactions/{subtxn['subtxn_id']}/abort",
            extra_headers={"X-Subtxn-Token": "invalid-token"},
        )
        assert resp.status_code in (401, 403), (
            f"Expected 401/403, got {resp.status_code}: {resp.text}"
        )

    def test_commit_requires_an_attempt(self, client, txn, namespace, table_orders):
        """Committing a subtransaction names the attempt being committed (X-Subtxn-Attempt)."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        resp = client.post(
            f"/transactions/{txn['txn_id']}/subtransactions/{subtxn['subtxn_id']}/commit",
            extra_headers={"X-Subtxn-Token": subtxn["subtxn_token"]},
        )
        assert resp.status_code == 400, f"{resp.status_code}: {resp.text}"

    def test_commit_requires_the_attempt_branch(self, client, txn, namespace, table_orders):
        """An attempt whose branch was never created cannot be committed."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        attempt = _start_attempt(client, txn, subtxn)
        resp = _commit_attempt(client, txn, subtxn, attempt)
        assert resp.status_code == 400, f"{resp.status_code}: {resp.text}"

    def test_commit_attempt_returns_204(self, client, txn, namespace, table_orders):
        """An attempt committed from its branch stages the subtransaction (204)."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        resp = _run_empty_attempt(client, txn, namespace, subtxn)
        assert resp.status_code == 204, f"{resp.status_code}: {resp.text}"

    def test_commit_wrong_token_rejected(self, client, txn, namespace, table_orders):
        """A commit with a wrong X-Subtxn-Token is rejected before anything else is checked."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        attempt = _start_attempt(client, txn, subtxn)
        _create_branch(client, namespace, subtxn, attempt)
        resp = _commit_attempt(client, txn, {**subtxn, "subtxn_token": "not-a-real-token"}, attempt)
        assert resp.status_code in (401, 403), (
            f"Expected 401/403, got {resp.status_code}: {resp.text}"
        )

    def test_first_attempt_to_commit_wins(self, client, txn, namespace, table_orders):
        """Once one attempt has committed, a second attempt's commit is rejected (409)."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        slow = _start_attempt(client, txn, subtxn)
        _create_branch(client, namespace, subtxn, slow)
        assert _run_empty_attempt(client, txn, namespace, subtxn).status_code == 204
        resp = _commit_attempt(client, txn, subtxn, slow)
        assert resp.status_code == 409, f"{resp.status_code}: {resp.text}"

    def test_repeated_commit_by_the_winning_attempt_succeeds(
        self, client, txn, namespace, table_orders
    ):
        """A repeated COMMIT SUBTRANSACTION from the attempt that won returns 204, not 409, so a
        worker whose response was lost can resend it."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        attempt = _start_attempt(client, txn, subtxn)
        _create_branch(client, namespace, subtxn, attempt)
        assert _commit_attempt(client, txn, subtxn, attempt).status_code == 204
        resp = _commit_attempt(client, txn, subtxn, attempt)
        assert resp.status_code == 204, f"{resp.status_code}: {resp.text}"

    def test_repeated_abort_subtransaction_succeeds(self, client, txn, namespace, table_orders):
        """Aborting an already aborted subtransaction returns 204."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        url = f"/transactions/{txn['txn_id']}/subtransactions/{subtxn['subtxn_id']}/abort"
        headers = {"X-Subtxn-Token": subtxn["subtxn_token"]}
        assert client.post(url, extra_headers=headers).status_code == 204
        resp = client.post(url, extra_headers=headers)
        assert resp.status_code == 204, f"{resp.status_code}: {resp.text}"

    def test_repeated_parent_commit_succeeds(self, client):
        """A repeated COMMIT of a committed transaction returns 204."""
        txn = _begin(client)
        url = f"/transactions/{txn['txn_id']}/commit"
        headers = {"X-Txn-Token": txn["txn_token"]}
        assert client.post(url, extra_headers=headers).status_code == 204
        resp = client.post(url, extra_headers=headers)
        assert resp.status_code == 204, f"{resp.status_code}: {resp.text}"

    def test_abort_parent_after_subtxn_committed(self, client, namespace, table_orders):
        """Parent transaction can be aborted even after a subtransaction has been committed;
        the committed attempt's branch is never published."""
        txn = _begin(client)
        try:
            subtxn = _create_subtxn(client, txn, namespace, table_orders)
            _run_empty_attempt(client, txn, namespace, subtxn).raise_for_status()

            abort_resp = client.post(
                f"/transactions/{txn['txn_id']}/abort",
                extra_headers={"X-Txn-Token": txn["txn_token"]},
            )
            assert abort_resp.status_code == 204
        except Exception:
            _abort_txn(client, txn)
            raise

    def test_parent_commit_publishes_a_committed_subtransaction(
        self, client, namespace, table_orders
    ):
        """The parent COMMIT publishes the winning attempt (204) and is then COMMITTED."""
        txn = _begin(client)
        try:
            subtxn = _create_subtxn(client, txn, namespace, table_orders)
            _run_empty_attempt(client, txn, namespace, subtxn).raise_for_status()
            resp = client.post(
                f"/transactions/{txn['txn_id']}/commit",
                extra_headers={"X-Txn-Token": txn["txn_token"]},
            )
            assert resp.status_code == 204, f"{resp.status_code}: {resp.text}"
        except Exception:
            _abort_txn(client, txn)
            raise

    def test_open_subtransaction_blocks_parent_commit(self, client, txn, namespace, table_orders):
        """The parent COMMIT is refused (400) while a subtransaction is still in progress."""
        _create_subtxn(client, txn, namespace, table_orders)
        resp = client.post(
            f"/transactions/{txn['txn_id']}/commit",
            extra_headers={"X-Txn-Token": txn["txn_token"]},
        )
        assert resp.status_code == 400, f"{resp.status_code}: {resp.text}"

    def test_rollback_subtransaction_reopens_for_retry(
        self, client, txn, namespace, table_orders
    ):
        """POST /subtransactions/{id}/rollback with reopen_for_retry=true keeps the subtransaction
        OPEN so the same subtxn_id + token can be re-claimed by another worker.
        """
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        resp = client.post(
            f"/transactions/{txn['txn_id']}/subtransactions/{subtxn['subtxn_id']}/rollback",
            {"reopen_for_retry": True},
            extra_headers={"X-Subtxn-Token": subtxn["subtxn_token"]},
        )
        assert resp.status_code == 204

    def test_rollback_subtransaction_wrong_token_rejected(
        self, client, txn, namespace, table_orders
    ):
        """rollback with an invalid X-Subtxn-Token must be rejected (401 or 403)."""
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        resp = client.post(
            f"/transactions/{txn['txn_id']}/subtransactions/{subtxn['subtxn_id']}/rollback",
            {"reopen_for_retry": True},
            extra_headers={"X-Subtxn-Token": "not-a-real-token"},
        )
        assert resp.status_code in (401, 403), (
            f"Expected 401/403, got {resp.status_code}: {resp.text}"
        )

    def test_rollback_then_recommit_succeeds(
        self, client, txn, namespace, table_orders
    ):
        """After a rollback (reopen), a new attempt at the same subtransaction can commit
        (simulates retry by another worker with the same subtxn_id + token).
        """
        subtxn = _create_subtxn(client, txn, namespace, table_orders)
        attempt = _start_attempt(client, txn, subtxn)
        client.post(
            f"/transactions/{txn['txn_id']}/subtransactions/{subtxn['subtxn_id']}/rollback",
            {"reopen_for_retry": True},
            extra_headers={
                "X-Subtxn-Token": subtxn["subtxn_token"],
                "X-Subtxn-Attempt": str(attempt["attempt"]),
            },
        ).raise_for_status()
        resp = _run_empty_attempt(client, txn, namespace, subtxn)
        assert resp.status_code == 204, f"{resp.status_code}: {resp.text}"

    def test_abort_subtransaction_is_permanent(
        self, client, namespace, table_orders
    ):
        """POST /subtransactions/{id}/abort permanently abandons the subtransaction — the parent
        transaction can still commit; the aborted subtransaction is skipped.
        """
        txn = _begin(client)
        try:
            subtxn = _create_subtxn(client, txn, namespace, table_orders)
            abort_resp = client.post(
                f"/transactions/{txn['txn_id']}/subtransactions/{subtxn['subtxn_id']}/abort",
                extra_headers={"X-Subtxn-Token": subtxn["subtxn_token"]},
            )
            assert abort_resp.status_code == 204
            assert _start_attempt_status(client, txn, subtxn) == 400
            commit_resp = client.post(
                f"/transactions/{txn['txn_id']}/commit",
                extra_headers={"X-Txn-Token": txn["txn_token"]},
            )
            assert commit_resp.status_code == 204, f"{commit_resp.status_code}: {commit_resp.text}"
        except Exception:
            _abort_txn(client, txn)
            raise

    def test_two_subtransactions_different_tables(
        self, client, txn, namespace, table_orders, table_customers
    ):
        """Orchestrator can create subtransactions for two different tables in one transaction."""
        s1 = _create_subtxn(client, txn, namespace, table_orders)
        s2 = _create_subtxn(client, txn, namespace, table_customers)
        assert s1["subtxn_id"] != s2["subtxn_id"]
        assert s1["operations"][0]["table_uuid"].endswith(table_orders)
        assert s2["operations"][0]["table_uuid"].endswith(table_customers)

