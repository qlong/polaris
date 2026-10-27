<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Multi-Table Transactions on the Iceberg REST Catalog — Design

Iceberg's REST catalog commits one table atomically, and can even apply a prepared bundle of changes
to several tables atomically in a single request ([§2](#2-the-core-idea-coordinate-in-the-catalog)).
What it lacks is a multi-table, multi-statement *transaction*: no `BEGIN`/`COMMIT` that spans
statements or independent workers, and no automatic way to *find* one consistent instant across
tables — time travel (`AS OF`) can read each table at a chosen point, but nothing tells a reader which
per-table snapshots belong together (tags must be hand-coordinated by writers, and timestamps are each
writer's clock). This document describes a design that adds that transaction layer, implemented as an
additive extension to Apache Polaris.

It is written to be read without reading the code. **Part I** is the architecture and vocabulary a
contributor needs to navigate the implementation. **Part II** is the behavior — reads, writes,
isolation, conflicts, lifecycle — at a level a reviewer can judge and discuss. **Part III** is the
rationale: the choices we made and the tradeoffs behind them. Appendix C maps the concepts to their
PostgreSQL analogues for readers with that background; nothing in Parts I–III depends on it.

The design borrows the shape of a classic database transaction manager, but the reasoning is always
from what the lakehouse needs — the correspondence to PostgreSQL is corroboration, not justification.

---

## Part I — What it is

### 1. The problem

A lakehouse dataset is usually several tables that only mean something together — an `orders` fact
and its `customers` dimension, an `events` log and the `state` it drives, a ledger's debits and
credits. Iceberg keeps each table individually consistent, but nothing keeps *related* tables
consistent with each other. Two failure modes follow:

- **Partial multi-table write (no cross-table atomicity).** Load new `orders` and the new `customers`
  they reference, and you write two independent commits. Between them the dataset is broken — orders
  pointing at customers that do not exist yet. No commit order avoids it: each table needs the other,
  so a reader in the gap always catches a half-applied change. And it happens on every run, not only
  on failure — a crash just makes a transient gap permanent.
- **Torn multi-table read (no cross-table read consistency).** Even when every write is atomic, a
  reader scans several tables one at a time. If a writer commits in between, the reader joins one
  table's old state against another's new state — a combination that never actually existed.

A correct system must provide two guarantees: a set of table changes becomes visible **all at once or
not at all**, and a reader can pin **one instant** that every table it reads resolves against.

### 2. The core idea: coordinate in the catalog

In a lakehouse a table's current version is a **pointer the catalog publishes** — "table `orders`
lives at this metadata file." A commit is the catalog swapping that pointer. Data files are immutable;
what is visible is entirely a function of which pointer the catalog advertises.

That fixes where a multi-table transaction can live:

> Only the authority that owns the table pointers can swap several of them atomically in one step —
> and in a lakehouse, that authority is the catalog.

An engine sees the catalog as a remote API; it cannot swap two pointers atomically, and two engines
racing on the same table cannot referee each other. A separate coordinator either gets authority over
the pointers — at which point it *is* the catalog — or coordinates with the catalog across two
authorities, which is two-phase commit, the thing we want to avoid. So the catalog is the one place a
multi-table commit is a single local transaction instead of a distributed handshake.

**Relationship to the existing multi-table commit.** The Iceberg REST spec already has
`POST /v1/{prefix}/transactions/commit`, and Polaris implements it: one request carrying changes for
several tables, each with its own requirements (e.g. `assert-ref-snapshot-id`), applied all-or-nothing.
This design's `COMMIT` **is** that request — the publish step of every transaction is one
`commitTransaction` bundle ([§11](#11-commit-protocol)). What the bundle alone does not provide is a
*transaction* around it:

- no `BEGIN`/`COMMIT` boundary spanning several statements, so SQL engines can't use it for
  `INSERT …; INSERT …` (each still commits per table);
- no place to put work in progress — a statement's changes must either be committed to the table or
  held in client memory until the bundle is sent;
- no shared read point while the bundle is built — the per-table loads are independent reads that can
  be torn;
- no isolation level;
- no fan-out — one client must assemble every change, so independent workers can't each contribute
  part of one atomic commit.

This design adds that layer — `BEGIN`/`COMMIT`, staging on Iceberg branches, a `read_point`, isolation
levels, savepoints, and subtransactions — on top of the same single-step swap.

### 3. Architecture at a glance

```
  Spark (Polaris plugin)          Trino / any reader
    │                                  │
    │ branch writes, COMMIT bundle     │ loadTable?txn_snapshot=<handle>
    │ fan-out: /polaris/v1/…/transactions
    ▼                                  ▼
┌───────────────────────────────────────────────────────────────┐
│  Polaris REST catalog  (stateless process; scales out)         │
│    IcebergCatalogHandler       — commitTransaction, pinned reads│
│    TransactionCatalogAdapter   — fan-out endpoints (JAX-RS)     │
│    TransactionService          — fan-out lifecycle             │
│    BranchPublish               — per-table publish rule         │
│    TransactionReaper           — lease expiry, GC               │
└───────────────────────────────────────────────────────────────┘
                     │  all state in SQL
                     ▼
        Backing database (PostgreSQL)   ← atomicity lives here
```

Work in progress lives in the tables themselves: every write goes to an **Iceberg branch** of the table
it changes, and `main` — what everyone else reads — moves only at `COMMIT`. The catalog contributes
three things: an atomic multi-table publish, a commit-order clock (`commit_scn`) that makes consistent
reads possible, and, for fan-out writes only, a durable rendezvous that independent workers attach to.

The **catalog server process is stateless**: it keeps no transaction state in memory between
requests. All state lives in the backing database, so any node serves any request, and a crash loses
nothing. Atomicity is the backing DB's job — a multi-table commit is one local SQL transaction, not a
distributed protocol.

The pieces a contributor will look for:

| Component | Role |
|---|---|
| `TransactionManager`, `BranchStaging` (Spark plugin) | client-side transaction state, branch creation, savepoints, publish of a single-session transaction |
| `BranchPublish` | the per-table publish rule (fast-forward or append rebase); one copy in `polaris-core` for the server and one in the Spark plugin, kept identical by `BranchPublishCopyTest` |
| `IcebergCatalogHandler` | `commitTransaction` (the atomic publish) and pinned `loadTable` reads |
| `TransactionCatalogAdapter` | JAX-RS resource for the fan-out REST surface ([Appendix A](#a-rest-api-surface)) |
| `TransactionService` | fan-out begin/commit/abort, subtransactions and attempts |
| `TransactionReaper` | expires leased transactions, advances the GC watermark, purges history |
| `JdbcTransactionPersistence` | all SQL against the transaction tables |

### 4. Core concepts and vocabulary

Defined once, used throughout:

- **Staging branch** — an Iceberg branch of one table that holds a transaction's uncommitted writes.
  Readers of `main` never see it. Created at the transaction's base snapshot **S0** for that table.
- **Publish** — moving `main` to the staging branch's head and dropping the branch, for every table of
  the transaction, in one atomic catalog commit.
- **Transaction** (`txn_id`) — a server-side write transaction. **Only fan-out writes have one.** A
  single-session transaction lives entirely in the client session until its `COMMIT`.
- **Subtransaction** (`subtxn_id`) — the unit a fan-out worker owns: one or more tables that succeed,
  fail, or retry together. Addressed by `subtxn_id` + `subtxn_token`.
- **Attempt** — one try at a subtransaction. Each attempt writes on its own branch; the first attempt
  to commit wins, so a retried or duplicated worker can never publish twice.
- **Operation** (`op_id`) — one table of a subtransaction, with its base snapshot and, once staged, the
  frozen branch head to publish.
- **`commit_scn`** — a per-catalog commit-order counter. Every commit is stamped with the next value,
  allocated transactionally so the stamp order equals true commit order.
- **`read_point`** — a captured `commit_scn` cutoff: "everything committed at or before this." One
  number that defines a consistent instant.
- **`TxnSnapshot`** — a reader's pinned view, carrying a `read_point`. For a standalone read it is an
  **opaque handle** with no server row; only a fan-out `REPEATABLE_READ` transaction persists one.
- **`committed_table_snapshots`** (CTS) — the mapping from `commit_scn` to the concrete Iceberg
  metadata each commit produced. Turns a `read_point` into a per-table Iceberg snapshot.

Two things are both called "snapshot" and must not be confused: a **`TxnSnapshot`** is a
transaction-level read point; an **Iceberg table snapshot** is Iceberg's native per-table
point-in-time. CTS bridges the first to the second.

**Two write use cases**, referenced throughout:

- **Use Case 1 — single-session write.** One client session does `BEGIN … COMMIT` and writes every
  table itself. Each written table gets a staging branch; `COMMIT` publishes them all in one
  `commitTransaction` bundle. No server-side transaction exists.
- **Use Case 2 — fan-out write.** An orchestrator opens a server-side transaction and creates one
  subtransaction per unit of work; independent workers (separate processes, engines, or machines)
  each write their tables on their own attempt branch and commit their slice; the orchestrator's
  `COMMIT` publishes every staged slice together.

### 5. The data model

Transaction state is in the catalog's backing database
(`persistence/relational-jdbc/src/main/resources/{postgres,h2}/schema.sql`, schema version 7; the
CockroachDB schema has no transaction tables). Ids of fan-out objects (`txn_id`, `subtxn_id`,
`op_id`, `txn_snapshot_id`) come from one monotonic sequence. The commit clock is a **separate**
transactional counter, `commit_scn_counter` — the two id spaces are distinct and never mixed
(see [§14](#14-a-single-read_point)).

**Read resolution — used by every transaction, and by plain commits**

| Table | Holds | Notes |
|---|---|---|
| `committed_table_snapshots` | `(table, commit_scn, iceberg_snapshot_id, metadata_location, committed_at)` per commit | keyed by the table's numeric entity id, so history follows the table, not its name; resolution reads the newest row with `commit_scn <= read_point` |
| `commit_scn_counter` | one `scn` row per `(realm, catalog)` | bumped `SET scn = scn + 1 RETURNING scn` inside the commit transaction |
| `txn_watermark` | one purge horizon per `(realm, catalog)` | CTS rows below it are purgeable, except the newest survivor per table ([§12](#12-garbage-collection-and-cleanup)); the column is named `watermark_txn_id` but holds a `commit_scn` |

**Fan-out lifecycle — Use Case 2 only**

| Table | Holds | Key columns |
|---|---|---|
| `transactions` | one row per fan-out transaction | `txn_id` PK, `txn_token`, `owner_principal`, `status`, `isolation`, `txn_snapshot_id` (NULL for READ_COMMITTED), `expires_at` |
| `subtransactions` | one unit of fan-out work | `subtxn_id` PK, `txn_id`, `name` (optional, unique per transaction), `subtxn_token`, `status` (OPEN/STAGED/ABORTED), `attempt` (latest attempt number) |
| `transaction_operations` | one table of a subtransaction | `op_id` PK, `txn_id`, `subtxn_id`, `table_uuid` (the `ns.table` name), `table_entity_id`, `base_snapshot_id` (S0), `branch_name` and `branch_head_snapshot_id` (the winning attempt's branch and its frozen head) |
| `txn_snapshots` | the read point of a fan-out `REPEATABLE_READ` transaction | standalone reads persist nothing — they carry the read point in an opaque handle |

A partial unique index on `transaction_operations (txn_id, table_uuid)` over non-aborted rows enforces
that a table belongs to at most one subtransaction of a transaction.

There are no lock tables: concurrency is decided at publish ([§9](#9-conflicts-and-concurrency-control)).

---

## Part II — How it behaves

### 6. Reads: consistent multi-table snapshots

A consistent multi-table read pins **one `read_point`** and resolves every table against it.

1. The client acquires a read point (`POST /transaction-snapshots`, or implicitly when a fan-out
   `REPEATABLE_READ` transaction begins). The server reads the current `commit_scn` and hands it back
   as an **opaque handle** — `base64url({"v":1,"r":<read_point>})`. For a standalone read that is the
   whole cost: one `SELECT` of the commit counter, **no server row written**. The response carries
   only the handle; clients never see or compute the `read_point`.
2. The client passes the handle on every read: `loadTable?txn_snapshot=<handle>`.
3. The server decodes the handle, extracts `read_point`, and resolves the table:

   ```sql
   SELECT iceberg_snapshot_id, metadata_location
   FROM   committed_table_snapshots
   WHERE  realm_id = ? AND catalog_id = ? AND table_uuid = ?
     AND  commit_scn <= :read_point
   ORDER BY commit_scn DESC
   LIMIT 1;
   ```

   It returns that immutable `metadata_location`; the client reads it directly. Every table resolves
   at the same cutoff, so the view is consistent even if a writer commits mid-read (a higher
   `commit_scn` is simply `> read_point` and invisible).

**Fan-out read.** Because the handle is a self-contained string, an orchestrator acquires it once and
hands it to many workers or engines. Each decodes and resolves independently — no shared row, no
coordination. Two Spark jobs minutes apart, or a Spark job and a Trino query, all read the same
dataset version. Any client that can add the parameter to `loadTable` can take part: the Spark plugin
does, and Trino needs a small change to its Iceberg connector, prototyped in a fork.

**The handle carries no authority.** It is a read-point reference, not an auth or capability token.
Access is gated by the request's own credentials (the catalog already authorizes the principal for
the table); the handle rides inside an already-authorized request. A forged `read_point` can at worst
corrupt the caller's *own* read — it cannot cross a tenant boundary or read anything the caller
couldn't already. Encoding is for opacity and evolvability (clients treat it as opaque, like a
pagination cursor), not secrecy; an untrusted-client deployment can add an HMAC for integrity, but
correctness never rests on it.

**Fail closed.** A pinned read never falls back to a different instant:

| Case | Result |
|---|---|
| malformed handle (bad encoding, unknown version) | `400` |
| history at the read point was purged ([§12](#12-garbage-collection-and-cleanup)) | `410 Gone` — take a new snapshot |
| the table was created after the read point | table not found |
| the table has no recorded history at all ([§17](#17-mixed-write-paths-and-cts-completeness)) | error |
| a surviving row whose `metadata.json` was deleted by external Iceberg maintenance | the file read fails |

Pinned reads are served only by native Polaris catalogs; a federated catalog rejects `txn_snapshot`.

### 7. Writes: stage on a branch, then publish atomically

A multi-table write is two phases: **prepare quietly, then reveal all at once.**

```
BEGIN
   write table A   → commits to A's staging branch (main untouched)
   write table B   → commits to B's staging branch
COMMIT
   one atomic catalog commit moves A.main and B.main to their branch heads,
   drops both branches, and stamps one commit_scn
```

Each write is an ordinary Iceberg commit — data files, manifests, a new `metadata.json` — except that it
advances the table's staging branch instead of `main`. The files are physically present and the branch
is visible in the table's refs, but nothing that reads `main` sees them. Publishing is one short local
DB transaction ([§11](#11-commit-protocol)): every table's `main` moves, a `committed_table_snapshots`
row is inserted per table with a single shared `commit_scn`, and the branches are removed in the same
commit. Commits ⇒ every `main` moved; fails ⇒ none did.

**Abort needs no undo.** Since staged snapshots are revealed only by moving `main`, aborting means never
publishing and dropping the branches. Their data files become unreferenced once the branch is gone and
are reclaimed by Iceberg's normal orphan-file cleanup.

Staging on branches is Iceberg's own write-audit-publish pattern; this design adds the transaction
around it — which tables, which base, one atomic publish, and a consistent read point.

**Use Case 1 — single session.** In the Spark plugin, `BEGIN TRANSACTION` records the isolation level
in the session and calls nothing. The first time a statement *writes* a table, the plugin creates that
table's staging branch at S0 (an ordinary Iceberg ref update) and from then on reads and writes the
table on the branch — so the session sees its own writes. Plain reads never create branches. All tables
of one transaction share one branch name, `txn_<random>`, kept in the session. `COMMIT` builds the
publish for each written table ([§9](#9-conflicts-and-concurrency-control)) and sends them as one
standard `commitTransaction` bundle; `ROLLBACK` drops the branches. The server sees ordinary Iceberg
commits throughout and keeps no transaction row.

**Savepoints (single session).** `SAVEPOINT s`, `ROLLBACK TO [SAVEPOINT] s` and `RELEASE [SAVEPOINT] s`
follow PostgreSQL semantics. A savepoint records each written table's branch head in the session;
`ROLLBACK TO` resets every branch to its saved head in one atomic `commitTransaction`, asserting each
branch is still where the session last saw it. A table first written after the savepoint leaves the
transaction (its branch is dropped). Savepoints are entirely client-side — no server endpoint.

**Use Case 2 — fan-out.**

1. The orchestrator begins a server-side transaction (`POST /transactions`, receiving `txn_id` and
   `txn_token`) and creates subtransactions (`CREATE SUBTRANSACTION FOR t1, t2` in the plugin). Each
   records, per table, the base snapshot S0 — the table's snapshot at the transaction's read point under
   `REPEATABLE_READ`, the latest under `READ_COMMITTED` — and returns `subtxn_id` + `subtxn_token`. Write
   privilege on every table is checked here. A table can belong to only one subtransaction.
2. A worker attaches with only `subtxn_id` + `subtxn_token`, starts an **attempt**, and creates the
   attempt's branch on each of its tables at S0. The branch name is derived from the secret token and
   the attempt number, so the server can name it without storing anything per attempt. The worker
   writes on the branch and reads every other table at the parent's read point.
3. The worker commits its subtransaction with the attempt number. The server checks that the attempt's
   branch exists on every table, **freezes** each branch head, and flips the subtransaction
   `OPEN → STAGED` — first attempt wins. A failed worker can `ROLLBACK SUBTRANSACTION` to drop its
   branches and leave the subtransaction open for a new attempt.
4. The orchestrator's `COMMIT` publishes every staged subtransaction's frozen heads in one atomic commit.

A single transaction cannot mix the two: a session that started single-session writes cannot create
subtransactions, and vice versa.

### 8. Isolation levels

Two levels are implemented, named as in SQL; a third is future work. They differ in what a
transaction **reads**; the write rule ([§9](#9-conflicts-and-concurrency-control)) is the same for both.

| Level | What a reader sees | Mechanism |
|---|---|---|
| **READ COMMITTED** | latest committed data, per statement | no handle, no pin; S0 of a written table is its latest snapshot at the first write |
| **REPEATABLE READ** *(default)* | one frozen instant for the whole transaction, across every table | one `read_point` captured at the first table access (single session) or at begin (fan-out), reused for every read; S0 is the table's snapshot at that read point |
| **SERIALIZABLE** *(future)* | full serializability (no write skew) | REPEATABLE READ + read-set tracking + write-skew detection at commit |

REPEATABLE READ here *is* snapshot isolation — the read view is fixed at the file level, so phantom
reads cannot occur within a transaction. Both levels read their own writes: a written table is read
from its staging branch. A read-only transaction is stateless at both levels — `REPEATABLE READ` mints
one handle, `READ COMMITTED` makes no transaction call at all.

| Anomaly | READ COMMITTED | REPEATABLE READ | SERIALIZABLE |
|---|---|---|---|
| Dirty read | never | never | never |
| Non-repeatable read | possible | never | never |
| Phantom read | possible | never | never |
| Lost update | never | never | never |
| Write skew | possible | possible | never |

Lost updates cannot happen at either level: a transaction whose rewrite (update, delete, merge,
overwrite) would land on a table that moved since S0 fails at publish rather than overwrite the other
commit.

### 9. Conflicts and concurrency control

There are **no locks**. Writers never block each other or readers: each transaction (or fan-out
attempt) writes on its own branch, and `main` moves only at publish, where conflicts are decided. Each
table's publish is built by `BranchPublish` from three snapshots — S0 (the branch's base), the frozen
branch head, and the table's current `main`:

| Case | Publish | Conflict? |
|---|---|---|
| branch unwritten (head = S0) | drop the branch | never |
| `main` still at S0 | **fast-forward**: assert `main` = S0, set `main` to the head, drop the branch | never — only `main` moving in the meantime |
| `main` moved, the branch only **appended** | **rebase**: cherry-pick the branch's appends onto the current `main`, assert `main` is still that snapshot, drop the branch | never — appends add files and touch no existing data, exactly as a plain Iceberg append retries |
| `main` moved, the branch **rewrote** data (update, delete, merge, overwrite) | — | **fails** — first committer wins |

The rebase applies at both isolation levels: a `REPEATABLE READ` transaction still reads its pinned
instant, but its appends land on top of whatever committed meanwhile. Every publish also asserts that
the branch is still at the frozen head, so a write that lands on a branch after it was frozen makes the
publish fail instead of slipping in.

The whole transaction's publish is one `commitTransaction` bundle, so the assertions are checked
together and the commit is all-or-nothing. If `main` moves during the publish itself, the bundle is
rebuilt from the new state and retried, up to four times.

A conflict fails the whole transaction:

- **single session** — `COMMIT` fails with Iceberg's `CommitFailedException` and the plugin drops the
  branches;
- **fan-out** — the parent `COMMIT` returns `409` (`SerializationFailure`), the server aborts the
  transaction and drops every attempt branch.

Within a fan-out transaction, workers cannot conflict with each other — each table has one owning
subtransaction — and "first attempt wins" arbitrates duplicated or retried workers: once an attempt
commits its subtransaction, any other attempt's commit returns `409` and its branches are dropped.

### 10. Transaction lifecycle and failure handling

**Lazy and minimal.** `BEGIN` contacts nobody. A `REPEATABLE READ` transaction mints its read handle
on its first table access; a single-session write transaction creates a branch per written table and
talks to the server only through ordinary Iceberg commits; a fan-out transaction is created on the
server by its first `CREATE SUBTRANSACTION`. An empty `BEGIN … COMMIT`, or a read-only transaction,
costs the server at most one counter read.

**Single session.** Its state — isolation level, read handle, branch name, written tables and their S0,
savepoints — lives in the client session. `COMMIT` publishes; `ROLLBACK` or a failed `COMMIT` drops the
branches. If the client dies mid-transaction, nothing was published, so nothing is visible; the
staging branches are left behind on the tables it wrote ([§12](#12-garbage-collection-and-cleanup)).

**Fan-out.** A fan-out transaction is a server-side, token-addressed, DB-durable object keyed by
`(txn_id, txn_token)`. It survives the orchestrator's session and a server restart; any holder of a
token can drive its part — which is exactly how a worker attaches to a subtransaction it did not
create. A transaction leaves `IN_PROGRESS` once — by commit, abort, or reap — and requests are safe to
resend after a lost response: a repeated `COMMIT` of a committed transaction, a repeated subtransaction
commit by the winning attempt, and a repeated abort of an aborted subtransaction all succeed again.

**Lease + reaper.** Every fan-out transaction has an `expires_at` (default 3600 s, renewable;
renewing a subtransaction also renews its parent). `TransactionReaper` runs on every node from startup
(every 60 s, enabled by `polaris.transaction.reaper.enabled`, default on), marks expired `IN_PROGRESS`
transactions `ABORTED`, releases their read snapshot, advances the GC watermark, and purges history.
Running on all nodes is safe because every action is idempotent. **Safety never depends on the
reaper**: visibility is the publish, so an expired transaction's work is invisible regardless; the
reaper only reclaims space. The Spark plugin does not renew leases yet, so a fan-out transaction that
runs longer than its lease is reaped.

**Two workers on one subtransaction.** The `subtxn_token` is a transferable capability, so two workers
*could* be handed the same one — a retry racing a slow original, say. Each starts its own attempt and
writes its own branch; the first to commit wins, the other's commit gets `409` and its branches are
dropped. The loser cannot harm the winner: rollback and abort are refused (`400`) once the
subtransaction is STAGED, and a STAGED subtransaction cannot change until the parent commits or aborts.

### 11. Commit protocol

Both use cases end in the same atomic step: one `commitTransaction` bundle carrying each table's
publish ([§9](#9-conflicts-and-concurrency-control)). The difference is who builds it.

| Use case | Who builds the bundle | Who sends it |
|---|---|---|
| single session | the client, from its session's branches | the client, as a standard Iceberg REST `commitTransaction` |
| fan-out | the server, from the frozen heads of the STAGED subtransactions | the server, internally, on the orchestrator's `COMMIT` |

Inside the catalog, `commitTransaction` applies every table's requirements and updates to the buffered
metadata, then performs **one local DB transaction**: swap every table's metadata pointer (each guarded
by its entity version), allocate the next `commit_scn`, and insert one `committed_table_snapshots` row
per table at that shared `commit_scn`. Branch removal is part of the same metadata updates. If that SQL
transaction commits, every pointer moved; if it rolls back, none did. No reader ever sees a partial
state, and there is no distributed two-phase commit. `commit_scn` is allocated inside this same
transaction, so its order is exactly commit order ([§14](#14-a-single-read_point)).

The fan-out `COMMIT` in full:

1. Refuse (`400`) while any subtransaction is still OPEN; skip ABORTED ones.
2. For each table of each STAGED subtransaction, load the live table and build its publish from S0, the
   frozen head and the current `main`.
3. Send the bundle through `commitTransaction`, rebuilding and retrying if `main` moved meanwhile.
4. Mark the transaction COMMITTED, release its read snapshot, and drop leftover attempt branches (the
   losers' and rolled-back attempts').

Step 4 is a separate statement after the atomic publish. If it fails, the data is published but the
transaction row stays `IN_PROGRESS` until the reaper expires it; closing that gap is an open item
([§18](#18-scope-and-non-goals)).

### 12. Garbage collection and cleanup

Three things are reclaimed independently:

| Domain | Reclaims | Governed by | Safety |
|---|---|---|---|
| **CTS rows** | pointer history | watermark `W` (our purge) | `W` must be ≤ every live read point |
| **Staging branches** | refs left on tables | dropped at commit, abort, rollback, and for losing attempts | an extra branch is invisible to `main` readers |
| **Iceberg files** | data files, manifests, `metadata.json` | Iceberg snapshot expiry and orphan cleanup, per table, owned by the table owner | a deleted file makes a read fail (error, not stale data) |

**The watermark `W`** is the purge horizon for CTS, one row per `(realm, catalog)` in `txn_watermark`.
Invariant: `W ≤ read_point(t)` for every still-honorable read `t`. Over-advancing is a torn read
(bug); under-advancing is safe (it only retains extra history). It is the minimum of two floors:

```
W = MIN( write_floor, read_floor )
write_floor = MIN(read_point) over live fan-out REPEATABLE_READ transactions   -- exact; we own these rows
read_floor  = MAX(commit_scn) WHERE committed_at <= now - L - skew_pad          -- conservative
```

Fan-out transactions have rows, so their floor is exact. Standalone reads and single-session
transactions have **no rows** (the price of the stateless handle), so `read_floor` is derived
conservatively from a **lease `L`** (3600 s, plus a 30 s skew pad): the server retains pointer history
for `L` after a read point could have been issued, using the `(committed_at, commit_scn)` map already
in CTS. `L` is a server-side retention budget, not a client validity promise; a read whose history was
purged fails with `410` ([§6](#6-reads-consistent-multi-table-snapshots)). Both values are fixed in the
code today.

**Per-table survivor.** Purge keeps, per table, the newest row with `commit_scn <= W` (plus everything
above `W`), and deletes only rows strictly older than that survivor — so a reader pinned exactly at `W`
can still resolve a table that has not changed recently.

**Staging branches** are dropped whenever the transaction ends through a path that runs code: commit,
abort, rollback, a losing attempt, and a failed single-session `COMMIT`. Two paths leave branches
behind today: a fan-out transaction that is **reaped** (the reaper aborts the row but does not touch the
tables) and a single-session client that **crashes**. Nothing reads those branches, but nothing removes
them yet.

**Lifecycle rows** (`transactions`, `subtransactions`, `transaction_operations`, `txn_snapshots`) are
never purged today; they grow with the number of fan-out transactions.

**Why not extend Iceberg retention to the watermark?** Because that would let a leaked or long-lived
read pin physical storage indefinitely — the exact abandoned-context liability the stateless handle
avoids. Iceberg retention stays sovereign over files; when a file is gone, the read fails rather than
returning wrong data.

---

## Part III — Why (design decisions & tradeoffs)

### 13. Server-side transaction state — only where it is needed

The central choice is where in-flight transaction state lives. The answer is: **in the tables
themselves wherever possible, in the client session for what only one session needs, and on the server
only for what independent processes must share.**

**Work in progress lives in branches.** An Iceberg branch is a private, durable, already-supported
workspace inside the table: writes to it are ordinary Iceberg commits, readers of `main` never see
them, and moving `main` to it is an ordinary ref update. Staging there means the transaction layer
stores no metadata paths, no staged files and no per-statement state of its own.

**A single session needs no server state.** One client sees all of its own writes, so it can keep the
transaction's bookkeeping — which tables, which base, which branch — in its session, and hand the
catalog one atomic bundle at the end. The catalog's contribution is the atomic publish and the commit
clock, which it provides to every commit anyway.

**Fan-out needs a rendezvous.** Independent workers — separate processes, even separate machines and
engines — each contribute part of one transaction. They need a place every one of them can reach: to
learn their tables and base snapshots, to have exactly one attempt per unit accepted, and to have the
orchestrator's `COMMIT` find every staged slice. No client process can be that place; the catalog
already is. That is the only reason server-side transaction rows exist, and they hold only that
coordination — the data stays on the branches.

**Reads stay stateless.** A read needs only a cutoff value, which the client can carry itself. So a
standalone read opens no transaction and writes no row — it holds an opaque handle and resolves against
the shared commit history. This keeps the common, high-frequency path cheap and makes fan-out read a
matter of copying a string.

**What it costs, and the bound.** The server tier stays stateless (state is in the backing DB, so any
node serves any request); the operational cost is the database itself, already required for a
production catalog. Abandoned fan-out transactions are bounded by the lease + reaper.

The read path being *independent of its storage* also keeps SERIALIZABLE reachable: that level needs
durable read-set tracking, which re-materializes a row behind the same `TxnSnapshot` concept — an
evolution, not a redesign. (This is where the design corresponds to a classic transaction manager; see
[Appendix C](#c-postgresql-correspondence). The correspondence is reassurance that the shape is sound,
not the reason for it.)

### 14. A single `read_point`

Reader visibility is one number — a `commit_scn` cutoff — not a richer per-transaction visibility
set. This works because of how commits are recorded:

- A `committed_table_snapshots` row is written **only at commit**, and only for `main`; an aborted or
  in-flight transaction's work is on a branch and leaves no row. So the mere existence of a row means
  "committed" — there is nothing aborted or in-flight to filter out. The only question a reader asks is
  *ordering*: did this commit land at or before my cutoff? One monotonic value answers that completely.
- The cutoff is sound only if `commit_scn` order equals true commit order. `commit_scn` is allocated
  `UPDATE commit_scn_counter SET scn = scn + 1 RETURNING scn` **inside the same transaction as the
  pointer swap**. The row lock is held until that transaction commits, so a higher `commit_scn`
  becomes visible only after every lower one. A plain read of the counter then can never exceed a
  not-yet-visible commit — closing the assign-before-visible window a non-transactional sequence
  would leave open. The tradeoff is that commits serialize on the counter *within a catalog*
  (different catalogs are independent).

A richer visibility set (tracking specifically which in-flight transactions to exclude) is what a
system needs when uncommitted and committed versions physically coexist and must be filtered per row.
This design has no such coexistence, so it does not need one.

### 15. Why branches, and why no locks

An earlier version of this design staged each table's new `metadata.json` at a server-assigned path,
tracked it in the transaction rows, guarded it with server-side locks, and repaired conflicts with a
server-side merge. Staging on branches replaced all of that:

- **No new storage concept.** A branch is Iceberg's own; engines already read and write it, and
  `main` readers already ignore it. The server no longer accepts a client-written metadata path, so
  the trust boundary around staged metadata disappears ([§19](#19-security-considerations)).
- **Read-your-own-writes for free.** The session reads a written table from its branch, through the
  engine's normal Iceberg code.
- **Savepoints for free.** A savepoint is a branch head; rolling back to it is a ref reset.
- **The publish is a plain Iceberg commit.** Fast-forward and append rebase are ref updates and
  cherry-picks with ordinary requirements, sent through the existing `commitTransaction`. The same
  rule runs on the client (single session) and on the server (fan-out).

**Why no locks.** The dominant lakehouse workload is many concurrent appends, and appends never
conflict: the rebase replays them on top of whatever committed meanwhile, exactly as a plain Iceberg
append retries. What remains is a destructive change racing another commit on the same table. Under
optimistic control it fails at publish — first committer wins — which is the behavior Iceberg users
already get from a single-table commit. A lock would buy a wait instead of a failure for that case,
at the cost of lock state, lock leases and lock cleanup for every write. Pessimistic reservation for
long destructive jobs remains possible as an opt-in later; nothing in the model precludes it.

### 16. Overhead: is the protocol chatty, and does it get hot?

**Catalog calls.** Reads add nothing or one call; writes add a fixed number of ordinary commits.

- A **READ COMMITTED** read is byte-for-byte a plain catalog load — no transaction call. A
  **REPEATABLE READ** read adds exactly **one** call to mint the handle, then reuses it across every
  table and engine.
- A **single-session write** costs what the same writes cost without a transaction — each statement is
  one Iceberg commit, on the branch instead of `main` — plus one ref update per written table to create
  its branch, plus one `commitTransaction` at `COMMIT`.
- A **fan-out write** adds begin, one create per subtransaction, and per worker an attempt start,
  branch creation and a subtransaction commit, then the parent `COMMIT`. Workers run in **parallel**,
  so the critical path stays roughly constant as workers are added.

**Database cost.** `TxnPersistenceBenchmark` drives `JdbcTransactionPersistence` against a real
PostgreSQL (2000 iterations per cell; one run on a laptop, so treat the figures as orders of
magnitude). It measures the catalog database's bookkeeping only — no HTTP, no object storage — so the
cost of the branch writes themselves, which are ordinary Iceberg commits, is not in these numbers.
Median latency at one client, and throughput as clients increase:

| Operation | p50, 1 client | throughput, 4 → 32 clients |
|---|---|---|
| mint a read handle (`READ COMMITTED` needs none) | 0.12 ms | 20k–32k ops/s |
| resolve a table at a read point | 0.25 ms | 10k–14k ops/s |
| allocate `commit_scn` | 0.25 ms | 3.3k–4.8k ops/s |
| plain single-table commit (pointer swap + CTS row) | 0.41 ms | 2.0k–3.4k ops/s |
| begin a fan-out transaction | 0.64 ms | 3.4k–6.8k ops/s |
| transactional commit, 1 → 8 tables | 1.7 → 2.3 ms | 1.5k–1.7k (1 table) → 0.7k–0.9k (8 tables) ops/s |

The one point that serializes commits is the per-`(realm, catalog)` `commit_scn` counter, a single row
locked to commit. From 4 to 32 concurrent committers, transactional commit throughput levels off
(1.4k–1.8k ops/s for one table) and plain commits decline gently (3.4k to 2.0k ops/s) rather than
collapse — a serialization point, not a saturation point — and different catalogs never contend.
Reads hold up under write load: with 8 background writers, a pinned resolve keeps its throughput at 4
and 16 concurrent readers. A single reader's median varied between runs (0.27 ms and 0.52 ms against
0.25 ms with no writers), so that point is noisy.

Set against the operation it rides on, this is small: a single Iceberg commit is several sequential
object-store writes (data files, manifests, manifest list, `metadata.json`), each tens of
milliseconds — an order of magnitude more than the bookkeeping. (Reproduce:
`POLARIS_BENCH=true ./gradlew :polaris-relational-jdbc:test --tests "*.TxnPersistenceBenchmark"`.)

### 17. Mixed write paths and CTS completeness

Two paths can advance a table's `main`: a transaction's publish and the ordinary **plain path**
(`createTable`, `updateTable`, `registerTable`, and any other Iceberg commit through the catalog). If
only the transaction path recorded CTS rows, a table written both ways would have a *partial* history —
a pinned read could resolve a stale row that silently diverges from live state. The options were:

- **Enrollment.** Once a table has any CTS row, reject plain writes outside a transaction. Zero
  write-path cost, but a breaking change for plain clients.
- **Universal CTS (implemented).** Every commit, transactional or not, allocates a `commit_scn` and
  inserts a CTS row in the same JDBC transaction as the pointer swap. No breaking change and CTS stays
  complete; the cost is a counter bump + insert on every write and more purge load.
- **Resolve-time detection.** Detect the partial-history case at read time — useful as observability,
  not a standalone fix.

Plain commits therefore go through the same atomic entity swap + CTS insert as transactional ones, so
plain writers keep working unchanged and pinned readers see their commits in order.

The transaction schema is available on PostgreSQL and H2. On CockroachDB, and on non-JDBC metastores,
no CTS rows are written, every transaction endpoint returns `503`, and the reaper does nothing. The gate
is the database type: a PostgreSQL database still at an older schema version is not detected and fails
with SQL errors instead.

A table with **no** CTS row at all — one that predates the transaction schema and has not been written
since — cannot be resolved at a read point, and a pinned read of it fails
([§6](#6-reads-consistent-multi-table-snapshots)); writing the table once records its history.

### 18. Scope and non-goals

- **Additive and opt-in by design.** There is no table-format change and no server feature flag: the
  transaction endpoints are simply present, and a client that never calls them sees a stock Iceberg
  REST catalog. A client opts in per operation — pass a read handle for a consistent read, or wrap
  writes in `BEGIN`/`COMMIT`. Plain writes are never rejected; they are recorded in CTS like
  transactional ones ([§17](#17-mixed-write-paths-and-cts-completeness)).
- **REST catalog only.** Hive Metastore / Glue / JDBC catalogs are out of scope.
- **DML only.** Staging needs an existing Iceberg table, so `CREATE`/`ALTER`/`DROP` inside a
  transaction are not transactional: they apply immediately, as outside a transaction.
- **Single catalog.** A transaction is scoped to one `(realm, catalog)`.
- **SERIALIZABLE is future work.** REPEATABLE READ (snapshot isolation) and READ COMMITTED are the
  built, selectable levels.
- **Open items** (each called out where it applies):
  - the fan-out `COMMIT` marks the transaction committed after the atomic publish, as a separate
    statement ([§11](#11-commit-protocol));
  - staging branches of reaped fan-out transactions and crashed single-session clients are not removed,
    and lifecycle rows are never purged ([§12](#12-garbage-collection-and-cleanup));
  - the reaper runs on every node rather than one leader, and its interval and the read lease are
    fixed in code ([§10](#10-transaction-lifecycle-and-failure-handling)); the Spark plugin does not
    renew leases;
  - the transaction-snapshot row endpoints take no token ([§19](#19-security-considerations));
  - handles carry no HMAC for untrusted clients ([§6](#6-reads-consistent-multi-table-snapshots));
  - there is no limit on subtransactions per transaction and no cap on lease renewal;
  - the schema gate checks the database type, not the schema version
    ([§17](#17-mixed-write-paths-and-cts-completeness)).

### 19. Security considerations

**Tokens.** Authority over a fan-out transaction is split so each participant holds only what it needs:

- `txn_token` — held by the orchestrator; authorizes commit, abort, renew and creating subtransactions.
- `subtxn_token` — handed to one worker; authorizes starting attempts on and committing *its*
  subtransaction only. Its attempt branches are named from it, so another party cannot predict them.

Tokens are capability secrets (32 random bytes, compared in constant time), **not** authentication.
Every request is still authenticated with the caller's own credentials. A single-session transaction
has no tokens: all of its requests are ordinary Iceberg commits.

**Authorization.** A transaction grants no extra privilege. A single-session transaction's branch
writes and its `COMMIT` are ordinary table commits, authorized as such. A fan-out transaction checks
write privilege on every table when its subtransaction is created, and its publish goes through
`commitTransaction`, authorized like any multi-table commit. One gap remains: the transaction-snapshot
row endpoints (`getTransactionSnapshot`, `releaseTransactionSnapshot`, `renewTransactionSnapshot`) take
no token, so any principal with catalog access can act on such a row by id — including releasing a
fan-out transaction's read snapshot, which lets the purge move below that transaction's read point.
Until that is closed, **do not expose this extension to untrusted principals.** `owner_principal` is
recorded at begin for audit.

**No client-written staging path.** Staged work is ordinary branch commits, so it passes the same
checks as any commit. The
publish only moves refs and cherry-picks snapshots the branch already holds, and asserts each branch
and `main` is exactly where it was read. The server does not check that a worker wrote only its own
tables: a branch on a table outside its subtransaction is never published, only left behind.

**Blast radius.** The read handle carries no authority ([§6](#6-reads-consistent-multi-table-snapshots)).
A fan-out transaction's lease is 3600 s by default, renewable with no upper cap; when it expires, the
reaper aborts it.

### 20. Relationship to prior art & future direction

The Iceberg community has an open design discussion on multi-table transactions with two branches —
a stateless *CatalogSequenceNumber* (Option 1) and a stateful *TransactionContext* (Option 2). This
design is a **hybrid**: the read path borrows the stateless-handle idea (Option 1's thinking), while
fan-out coordination is server-side (converging with Option 2, arrived at independently). Staging on
branches narrows the stateful part to fan-out only: a single-session transaction holds no server state
until its one atomic `commitTransaction`. The community leans stateless on paper but the decision is
not settled — a working PoC is meant to inform it. The full landscape, positions, and provenance live
in the companion prior-art write-up; this doc does not re-argue them.

**Future direction.** The maximal-stateless endgame would embed `commit_scn` in the Iceberg table
metadata itself, so a reader resolves against the table's own metadata-log lineage and CTS's
resolution role disappears — the catalog stays thin. This needs an Iceberg **spec** change (a
first-class, interoperable field; retention that honors the catalog's lease rather than pruning
underneath it) and still leaves the read-floor time→scn derivation needing a home. Until the spec
carries `commit_scn` durably, CTS is the catalog-side stand-in that ships today. Note this direction
is the stateless branch, and it forecloses SERIALIZABLE the same way statelessness does — a stance,
not a settled conclusion.

---

## Appendix

### A. REST API surface

Transaction endpoints are a Polaris extension under `/polaris/v1/{prefix}/`
(`spec/polaris-catalog-apis/transaction-apis.yaml`). Pinned reads ride one optional parameter on the
existing `loadTable`. A single-session transaction uses only the read-handle endpoint and standard
Iceberg REST calls.

> **Naming note:** the extension's `POST /polaris/v1/{prefix}/transactions/{txn-id}/commit`
> (`commitPolarisTransaction`) commits an open fan-out transaction by id. It is distinct from the
> Iceberg REST spec's `POST /v1/{prefix}/transactions/commit`, which atomically applies a prepared
> multi-table bundle in one request — and which every publish, single-session or fan-out, ends in.

**Consistent read handles** — used by pure readers and `REPEATABLE READ` transactions.

```
POST   /polaris/v1/{prefix}/transaction-snapshots                          createTransactionSnapshot   → txn_snapshot handle
GET    /polaris/v1/{prefix}/transaction-snapshots/{txn-snapshot-id}        getTransactionSnapshot      (row-backed only)
DELETE /polaris/v1/{prefix}/transaction-snapshots/{txn-snapshot-id}        releaseTransactionSnapshot  (row-backed only)
POST   /polaris/v1/{prefix}/transaction-snapshots/{txn-snapshot-id}/renew  renewTransactionSnapshot    (row-backed only)
```

A standalone handle has no id and no row; it is never fetched, released or renewed. The three
id-addressed endpoints act on the read snapshot of a fan-out `REPEATABLE_READ` transaction.

**Fan-out transactions** — the orchestrator holds `txn_token` (header `X-Txn-Token`).

```
POST   /polaris/v1/{prefix}/transactions                   beginTransaction          → txn_id, txn_token
GET    /polaris/v1/{prefix}/transactions/{txn-id}          getTransaction
POST   /polaris/v1/{prefix}/transactions/{txn-id}/commit   commitPolarisTransaction  (X-Txn-Token)
POST   /polaris/v1/{prefix}/transactions/{txn-id}/abort    abortTransaction          (X-Txn-Token)
POST   /polaris/v1/{prefix}/transactions/{txn-id}/renew    renewTransaction          (X-Txn-Token)
```

**Subtransactions** — created by the orchestrator; each `subtxn_token` (header `X-Subtxn-Token`) handed
to one worker.

```
POST /polaris/v1/{prefix}/transactions/{txn-id}/subtransactions                        createSubtransaction        (X-Txn-Token)
GET  /polaris/v1/{prefix}/transactions/subtransactions/{subtxn-id}                     getSubtransaction           (X-Subtxn-Token)
POST /polaris/v1/{prefix}/transactions/{txn-id}/subtransactions/{subtxn-id}/attempts   startSubtransactionAttempt  (X-Subtxn-Token)
POST /polaris/v1/{prefix}/transactions/{txn-id}/subtransactions/{subtxn-id}/commit     commitSubtransaction        (X-Subtxn-Token, X-Subtxn-Attempt)
POST /polaris/v1/{prefix}/transactions/{txn-id}/subtransactions/{subtxn-id}/rollback   rollbackSubtransaction      (X-Subtxn-Token or X-Txn-Token)
POST /polaris/v1/{prefix}/transactions/{txn-id}/subtransactions/{subtxn-id}/abort      abortSubtransaction         (X-Subtxn-Token or X-Txn-Token)
POST /polaris/v1/{prefix}/transactions/{txn-id}/subtransactions/{subtxn-id}/renew      renewSubtransaction         (X-Subtxn-Token)
```

`getSubtransaction` needs no `txn-id`, so a worker can attach knowing only its subtransaction. It
returns the parent `txn_id` and the subtransaction's tables with their base snapshots. A rollback
reopens the subtransaction for a new attempt by default; an abort is permanent, and the parent commit
skips an aborted subtransaction. In the current code the first attempt is numbered 2.

**Pinned reads** — one optional parameter on the standard endpoint:

```
GET /v1/{prefix}/namespaces/{ns}/tables/{table}?txn_snapshot={handle}
```

Tier for upstreaming: the read parameter is a small, backward-compatible addition proposable to the
Iceberg REST spec now; the fan-out verbs are a Polaris-namespaced extension today.

### B. Behavioral examples

**Shared snapshot vs. independent snapshots (read).** Two Spark apps join `orders` and `customers`
downstream. If each acquires its own snapshot, a writer committing between the two acquisitions gives
them different instants. Instead the orchestrator acquires **one** handle (read point 5010, before
writer W's `commit_scn` 5011) and passes it to both; both resolve `orders` and `customers` as of 5010,
W excluded, regardless of when each app starts. To include W, acquire the handle *after* W commits.

**Reader vs. writer (no blocking).** A reader pinned at read point 5000 keeps seeing `orders` at its
pre-writer snapshot while a writer appends on its branch and publishes at `commit_scn` 5001 — the new
commit is `> 5000`, invisible to the reader. Neither blocks the other.

**Writer vs. writer, both append (both commit).** Two transactions append to `orders`. The first
publishes by fast-forward; the second finds `main` moved and rebases its appends on top. Both commit,
in either order, at either isolation level.

**Writer vs. writer, one rewrites (first committer wins).** Transaction A appends to `orders`;
transaction B, which began before A committed, deletes rows from `orders`. A publishes first. B finds
`main` moved and its branch holds a delete, so B's `COMMIT` fails and its branches are dropped; B can
retry from the new state. Had B published first, A's append would have rebased onto it.

**Savepoint.** A session writes `orders`, takes `SAVEPOINT s`, then writes `orders` again and
`customers` for the first time. `ROLLBACK TO s` resets `orders`' branch to its head at `s` and drops
`customers`' branch; `COMMIT` publishes only the first write to `orders`.

**Fan-out write (Use Case 2).** An orchestrator opens T1 and creates subtransactions for `orders` and
`customers`, handing each worker its `{subtxn_id, subtxn_token}`. Each worker starts an attempt, writes
its table on the attempt's branch, and commits its subtransaction. When both are STAGED, the
orchestrator commits T1; both tables become visible together. If a worker crashes, a replacement
starts a new attempt on the same subtransaction; if the orchestrator gives up, it aborts T1 and every
attempt branch is dropped — nothing partial is ever visible.

### C. PostgreSQL correspondence

This design borrows the shape of a classic MVCC transaction manager. The correspondence is provided
for readers with that background — it is orientation, not justification. Every mechanism in Parts
I–III stands on the lakehouse reasoning given there; a reader who skips this table loses nothing.

| PostgreSQL | This design | Note |
|---|---|---|
| Transaction id (`xid`) | `txn_id` | fan-out transactions only; a single session has none |
| Commit ordering | `commit_scn` | a *transactional* per-catalog counter, not a begin-time id |
| Snapshot horizon | `read_point` | a single cutoff, not the `(xmin, xmax, xip)` triple |
| Row version (`xmin`, tuple) | `committed_table_snapshots` row (`commit_scn`, `metadata_location`) | the versioned unit is a whole-table commit, not a row |
| Uncommitted tuples, invisible to others | writes on a staging branch | `main` readers never see them |
| Visibility test `xmin ≤ snapshot` | `commit_scn ≤ read_point` | existence of the row already means "committed" |
| `pg_export_snapshot()` | the exportable read handle | shareable across processes and engines |
| Read-only txns consume no `xid` | standalone reads get no `txn_id`, no row | just an opaque handle |
| `SAVEPOINT` / `ROLLBACK TO` | savepoint = branch heads | client-side; reset is one atomic ref update |
| First-updater-wins under `REPEATABLE READ` | a rewrite on a moved table fails at publish | appends rebase instead of failing |
| `VACUUM` removes dead versions | `purgeCommittedSnapshotsBelowWatermark` | GC below the watermark |
| Frozen tuple (`relfrozenxid`) | per-table survivor row kept by purge | kept until the table is dropped |
| CLOG (`pg_xact`) status | `transactions.status` | status off the read path, so one cutoff suffices |

The one deliberate divergence: PostgreSQL judges visibility **per row**, with committed and
aborted/in-flight tuples coexisting, so it needs the `(xmin, xmax, xip)` triple to filter them. Here
uncommitted work lives on a branch and a version reaches `main` only once committed, so ordering alone
decides visibility and a single `read_point` is enough ([§14](#14-a-single-read_point)).
