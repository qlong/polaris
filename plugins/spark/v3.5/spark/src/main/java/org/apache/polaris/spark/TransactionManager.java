/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.polaris.spark;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.polaris.spark.rest.GetSubtransactionRESTResponse;
import org.apache.polaris.spark.rest.SubtransactionAttemptRESTResponse;
import org.apache.polaris.spark.rest.SubtransactionOperationRESTResponse;
import org.apache.polaris.spark.rest.SubtransactionRESTResponse;
import org.apache.polaris.spark.rest.TransactionRESTResponse;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Manages Polaris multi-table transaction state for a single Spark catalog session.
 *
 * <p>State is stored in SparkSession conf so it survives across multiple loadTable calls and is
 * automatically per-session. Writes are staged on Iceberg branches and published atomically at
 * COMMIT. Three states:
 *
 * <ul>
 *   <li>NONE — no active transaction (pending_txn_isolation absent)
 *   <li>PENDING — BEGIN issued, no query has run yet (pending_txn_isolation set, txn_id absent)
 *   <li>ACTIVE — first query ran, snapshot pinned (both pending_txn_isolation and txn_id set)
 * </ul>
 *
 * <p>Worker mode is a special ACTIVE variant where the session runs one attempt of a
 * subtransaction: it writes only its subtransaction's tables, on the attempt's branch, and calls
 * commitSubtransaction rather than commitTransaction at the end.
 */
public class TransactionManager {
  private static final Logger LOG = LoggerFactory.getLogger(TransactionManager.class);

  // Basic txn conf keys — formatted with catalogName only
  static final String CONF_PENDING_ISOLATION = "spark.sql.catalog.%s.pending_txn_isolation";
  static final String CONF_TXN_ID = "spark.sql.catalog.%s.active_txn_id";
  static final String CONF_TXN_TOKEN = "spark.sql.catalog.%s.active_txn_token";
  static final String CONF_TXN_SNAPSHOT_ID = "spark.sql.catalog.%s.active_txn_snapshot_id";
  static final String CONF_SESSION_ISOLATION = "spark.sql.catalog.%s.isolation_level";

  // Externally-supplied snapshot to attach reads to (Pillar 2 — exportable TxnSnapshots). Set by
  // `USE SNAPSHOT <id>`, cleared by `USE SNAPSHOT NONE`. This is deliberately SEPARATE from
  // CONF_TXN_SNAPSHOT_ID: that one is the pin of the session's OWN transaction (set internally by
  // beginTransaction / worker GetSubtransaction), whereas this one is a read-only handle a
  // coordinator created via POST /transaction-snapshots and handed to this session. A session may
  // attach to an external snapshot without ever running BEGIN — reads resolve against the shared
  // read_point, no local transaction, no locks, no writes.
  static final String CONF_ATTACHED_SNAPSHOT_ID = "spark.sql.catalog.%s.attached_txn_snapshot_id";
  // Set to "true" when the current transaction was started with READ ONLY. In this mode no server
  // write transaction is created: REPEATABLE_READ pins via a stateless snapshot handle (zero rows);
  // READ_COMMITTED needs no server call at all. COMMIT and ROLLBACK are client-side no-ops.
  static final String CONF_READ_ONLY = "spark.sql.catalog.%s.txn_read_only";

  // Worker mode conf keys — formatted with catalogName only
  static final String CONF_WORKER_SUBTXN_ID = "spark.sql.catalog.%s.active_worker_subtxn_id";
  static final String CONF_WORKER_SUBTXN_TOKEN = "spark.sql.catalog.%s.active_worker_subtxn_token";
  // Comma-separated list of table keys this worker owns in the current subtransaction. A
  // subtransaction may span 1..N tables; all of them are committed as one unit.
  static final String CONF_WORKER_TABLES = "spark.sql.catalog.%s.active_worker_tables";
  // The worker's attempt number and the branch its writes go to.
  static final String CONF_WORKER_ATTEMPT = "spark.sql.catalog.%s.active_worker_attempt";
  static final String CONF_WORKER_BRANCH = "spark.sql.catalog.%s.active_worker_branch";

  // Single-session transactions stage writes on a per-transaction Iceberg branch (see
  // BranchStaging). CONF_BRANCH_TABLES lists the table keys that have a staging branch; each one's
  // base snapshot S0 is under branchS0ConfKey.
  static final String CONF_TXN_BRANCH = "spark.sql.catalog.%s.active_txn_branch";
  static final String CONF_BRANCH_TABLES = "spark.sql.catalog.%s.active_branch_tables";
  // Savepoints, oldest first: names, and per name the branch head of each table at that point.
  static final String CONF_SAVEPOINTS = "spark.sql.catalog.%s.active_savepoints";
  private static final String NO_SNAPSHOT = "none";

  static final String DEFAULT_ISOLATION = "REPEATABLE_READ";
  static final int DEFAULT_LEASE_SECONDS = 3600;

  private final PolarisRESTCatalog restCatalog;
  private final String catalogName;
  // Iceberg's REST catalog, used for the standard multi-table commit.
  private Catalog icebergCatalog;

  public TransactionManager(PolarisRESTCatalog restCatalog, String catalogName) {
    this.restCatalog = restCatalog;
    this.catalogName = catalogName;
  }

  public String catalogName() {
    return catalogName;
  }

  void setIcebergCatalog(Catalog icebergCatalog) {
    this.icebergCatalog = icebergCatalog;
  }

  // -------------------------------------------------------------------------
  // Single-session transactions (branch staging)
  // -------------------------------------------------------------------------

  /**
   * True inside a read-write, single-session transaction. No server-side write transaction exists:
   * writes go to a per-transaction branch and COMMIT publishes them in one multi-table commit. A
   * transaction becomes a fan-out transaction instead (server-side, see {@link #isBranchFanOut})
   * when its first statement is {@code CREATE SUBTRANSACTION FOR}.
   */
  public boolean isBranchMode(SparkSession spark) {
    return getConf(spark, CONF_PENDING_ISOLATION) != null
        && !"true".equals(getConf(spark, CONF_READ_ONLY))
        && !isWorkerMode(spark)
        && getConf(spark, CONF_TXN_ID) == null;
  }

  /** Fan-out and single-session writes cannot be mixed in one transaction. */
  private void requireNoSingleSessionWrites(SparkSession spark) {
    if (isBranchMode(spark) && !branchTables(spark).isEmpty()) {
      throw new IllegalStateException(
          "CREATE SUBTRANSACTION cannot follow writes made directly in this transaction:"
              + " in a fan-out transaction all data is written by subtransactions."
              + " COMMIT or ROLLBACK first.");
    }
  }

  /** The transaction's staging branch name, chosen on first use. */
  public String txnBranch(SparkSession spark) {
    String branch = getConf(spark, CONF_TXN_BRANCH);
    if (branch == null) {
      branch = "txn_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
      setConf(spark, CONF_TXN_BRANCH, branch);
    }
    return branch;
  }

  public boolean isBranchTable(SparkSession spark, TableIdentifier ident) {
    return branchTables(spark).containsKey(ident);
  }

  /**
   * Records that {@code ident} has a staging branch created at base snapshot {@code s0} (null: the
   * table had no snapshot).
   */
  public void recordBranchTable(SparkSession spark, TableIdentifier ident, Long s0) {
    String tableKey = identToKey(ident);
    spark.conf().set(branchS0ConfKey(tableKey), s0 != null ? String.valueOf(s0) : NO_SNAPSHOT);
    String tablesStr = getConf(spark, CONF_BRANCH_TABLES);
    setConf(
        spark,
        CONF_BRANCH_TABLES,
        tablesStr == null || tablesStr.isEmpty() ? tableKey : tablesStr + "," + tableKey);
  }

  /**
   * Tables with a staging branch, mapped to their base snapshot S0 (null: none; insertion order).
   */
  Map<TableIdentifier, Long> branchTables(SparkSession spark) {
    Map<TableIdentifier, Long> result = new LinkedHashMap<>();
    String tablesStr = getConf(spark, CONF_BRANCH_TABLES);
    if (tablesStr != null && !tablesStr.isEmpty()) {
      for (String tableKey : tablesStr.split(",")) {
        String s0 = spark.conf().getOption(branchS0ConfKey(tableKey)).getOrElse(() -> null);
        result.put(
            TableIdentifier.parse(tableKey), NO_SNAPSHOT.equals(s0) ? null : Long.valueOf(s0));
      }
    }
    return result;
  }

  private void commitBranches(SparkSession spark) {
    Map<TableIdentifier, Long> tables = branchTables(spark);
    if (tables.isEmpty()) {
      System.out.println("Nothing to commit — no table was written in this transaction.");
      return;
    }
    String branch = getConf(spark, CONF_TXN_BRANCH);
    Map<TableIdentifier, BranchPublish.TableChange> published;
    try {
      published = BranchStaging.publish(icebergCatalog, branch, tables);
    } catch (CommitFailedException e) {
      // A conflict that could not be rebased (more than appends on a moved table) aborts.
      dropBranchesQuietly(branch, tables);
      throw new CommitFailedException(
          e, "Transaction aborted (branch %s): a table changed since it was read: %s", branch, e);
    }
    List<String> outcomes = new ArrayList<>();
    published.forEach((table, change) -> outcomes.add(table + ": " + change.describe()));
    System.out.println("Transaction committed  (branch=" + branch + ", tables=" + outcomes + ")");
  }

  private void dropBranchesQuietly(String branch, Map<TableIdentifier, Long> tables) {
    try {
      BranchStaging.drop(icebergCatalog, branch, tables.keySet());
    } catch (RuntimeException e) {
      LOG.warn("Failed to drop staging branch {}; it expires with snapshot retention", branch, e);
    }
  }

  private String branchS0ConfKey(String tableKey) {
    return "spark.sql.catalog." + catalogName + ".active_branch_s0." + tableKey;
  }

  // -------------------------------------------------------------------------
  // Methods called by SQL command objects
  // -------------------------------------------------------------------------

  /**
   * Called by BeginTransactionCommand. Stores pending isolation; does NOT call REST yet.
   *
   * <p>When {@code readOnly} is true the behavior depends on isolation level:
   *
   * <ul>
   *   <li>READ_COMMITTED: no server call ever; COMMIT/ROLLBACK are no-ops.
   *   <li>REPEATABLE_READ: on the first {@code loadTable} a stateless snapshot handle is minted via
   *       {@code POST /transaction-snapshots} (zero DB rows); COMMIT/ROLLBACK are still no-ops.
   * </ul>
   */
  public void begin(SparkSession spark, String isolation, boolean readOnly) {
    String pendingIsolation = getConf(spark, CONF_PENDING_ISOLATION);
    if (pendingIsolation != null) {
      throw new IllegalStateException("Transaction already in progress. COMMIT or ROLLBACK first.");
    }
    setConf(spark, CONF_PENDING_ISOLATION, isolation);
    if (readOnly) {
      setConf(spark, CONF_READ_ONLY, "true");
    }
  }

  /**
   * @deprecated Use {@link #begin(SparkSession, String, boolean)}
   */
  @Deprecated
  public void begin(SparkSession spark, String isolation) {
    begin(spark, isolation, false);
  }

  /**
   * Called by SetTransactionIsolationCommand. Updates pending isolation if still PENDING; throws if
   * ACTIVE (isolation cannot be changed after first query — PostgreSQL rule).
   */
  public void setIsolationLevel(SparkSession spark, String isolation) {
    String txnId = getConf(spark, CONF_TXN_ID);
    if (txnId != null) {
      throw new IllegalStateException(
          "Cannot set isolation level after the first query — transaction is already ACTIVE.");
    }
    String pending = getConf(spark, CONF_PENDING_ISOLATION);
    if (pending == null) {
      throw new IllegalStateException("No transaction in progress. Use BEGIN first.");
    }
    setConf(spark, CONF_PENDING_ISOLATION, isolation);
  }

  /** Called by CommitTransactionCommand. */
  public void commit(SparkSession spark) {
    if (isWorkerMode(spark)) {
      throw new IllegalStateException(
          "Worker session: use COMMIT SUBTRANSACTION instead of COMMIT.");
    }

    String pending = getConf(spark, CONF_PENDING_ISOLATION);
    if (pending == null) {
      System.out.println("Nothing to commit — no active transaction.");
      return;
    }

    if (isBranchMode(spark)) {
      try {
        commitBranches(spark);
      } finally {
        clearConf(spark);
      }
      return;
    }

    // READ ONLY transactions have no server-side write transaction to commit.
    if ("true".equals(getConf(spark, CONF_READ_ONLY))) {
      clearConf(spark);
      System.out.println("Read-only transaction ended.");
      return;
    }

    String txnId = getConf(spark, CONF_TXN_ID);
    String txnToken = getConf(spark, CONF_TXN_TOKEN);

    boolean keepOpen = false;
    try {
      if (txnId != null && txnToken != null) {
        restCatalog.commitTransaction(Long.parseLong(txnId), txnToken);
        System.out.println("Transaction committed  (txn_id=" + txnId + ")");
      } else {
        System.out.println("Nothing to commit — no query ran in this transaction.");
      }
    } catch (org.apache.iceberg.exceptions.BadRequestException e) {
      // The server refused the COMMIT without aborting the transaction (e.g. a subtransaction is
      // still in progress). Keep it open so the caller can finish the work and COMMIT again, or
      // ROLLBACK. A conflict (409) aborts the transaction server-side, so that path still clears.
      keepOpen = true;
      throw e;
    } finally {
      if (!keepOpen) {
        clearConf(spark);
      }
    }
  }

  /** Called by RollbackTransactionCommand. */
  public void rollback(SparkSession spark) {
    if (isWorkerMode(spark)) {
      throw new IllegalStateException(
          "Worker session: use ROLLBACK SUBTRANSACTION instead of ROLLBACK.");
    }

    String pending = getConf(spark, CONF_PENDING_ISOLATION);
    if (pending == null) {
      System.out.println("Nothing to roll back — no active transaction.");
      return;
    }

    if (isBranchMode(spark)) {
      String branch = getConf(spark, CONF_TXN_BRANCH);
      try {
        if (branch != null) {
          BranchStaging.drop(icebergCatalog, branch, branchTables(spark).keySet());
        }
        System.out.println("Transaction rolled back  (branch=" + branch + ")");
      } finally {
        clearConf(spark);
      }
      return;
    }

    // READ ONLY transactions have no server-side state to abort.
    if ("true".equals(getConf(spark, CONF_READ_ONLY))) {
      clearConf(spark);
      System.out.println("Read-only transaction ended.");
      return;
    }

    String txnId = getConf(spark, CONF_TXN_ID);
    String txnToken = getConf(spark, CONF_TXN_TOKEN);

    try {
      if (txnId != null && txnToken != null) {
        restCatalog.abortTransaction(Long.parseLong(txnId), txnToken);
        System.out.println("Transaction rolled back  (txn_id=" + txnId + ")");
      } else {
        System.out.println("Transaction rolled back  (no query had run).");
      }
    } finally {
      clearConf(spark);
    }
  }

  // -------------------------------------------------------------------------
  // Method called by SparkCatalog.loadTable — the transaction's read point
  // -------------------------------------------------------------------------

  /**
   * Resolves the metadata location a read should use, at the session's read point.
   *
   * <ul>
   *   <li>No transaction → empty (latest), or the attached snapshot (USE SNAPSHOT)
   *   <li>Single-session or READ ONLY transaction, REPEATABLE_READ → a stateless snapshot handle,
   *       minted on the first read, pins every table
   *   <li>Fan-out (server-side) transaction, REPEATABLE_READ → the transaction's pinned snapshot
   *   <li>READ_COMMITTED → empty; reads use the latest committed version
   * </ul>
   *
   * <p>Tables this session has written are not resolved here: SparkCatalog serves them from their
   * branch (read-your-own-writes).
   */
  public Optional<String> resolveMetadataLocation(SparkSession spark, TableIdentifier ident) {
    if (getConf(spark, CONF_PENDING_ISOLATION) == null) {
      // No local transaction. But the session may be attached to an EXTERNAL snapshot handed to it
      // by a coordinator (USE SNAPSHOT <id>). If so, resolve every read against that shared
      // read_point — read-only, no locks, no writes. This is the consuming side of Pillar 2.
      String attached = getConf(spark, CONF_ATTACHED_SNAPSHOT_ID);
      if (attached != null) {
        String metadataLocation = restCatalog.resolveTableMetadataLocation(ident, attached);
        LOG.debug(
            "Resolved pinned metadata location for {} at ATTACHED snapshot {}: {}",
            ident,
            attached,
            metadataLocation);
        return Optional.of(metadataLocation);
      }
      return Optional.empty();
    }

    // READ ONLY, or a single-session transaction: no server-side write transaction.
    if ("true".equals(getConf(spark, CONF_READ_ONLY)) || isBranchMode(spark)) {
      String isolation = getConf(spark, CONF_PENDING_ISOLATION);
      if ("REPEATABLE_READ".equals(isolation)) {
        // Lazily mint a stateless snapshot handle (zero DB rows) on the first read.
        String snapHandle = getConf(spark, CONF_TXN_SNAPSHOT_ID);
        if (snapHandle == null) {
          snapHandle = restCatalog.createTransactionSnapshot(DEFAULT_LEASE_SECONDS);
          setConf(spark, CONF_TXN_SNAPSHOT_ID, snapHandle);
          System.out.println("Snapshot pinned  txn_snapshot=" + snapHandle);
        }
        String metadataLocation = restCatalog.resolveTableMetadataLocation(ident, snapHandle);
        LOG.debug(
            "Resolved pinned metadata location for {} at READ ONLY snapshot {}: {}",
            ident,
            snapHandle,
            metadataLocation);
        return Optional.of(metadataLocation);
      }
      // READ_COMMITTED + READ ONLY: no server call, reads see the latest committed version.
      return Optional.empty();
    }

    ensureTransactionStarted(spark);

    String snapHandle = getConf(spark, CONF_TXN_SNAPSHOT_ID);
    if (snapHandle == null) {
      // ACTIVE but READ_COMMITTED (no pinned snapshot) — reads use the latest committed version.
      return Optional.empty();
    }

    // ACTIVE + REPEATABLE_READ — resolve via pinned snapshot (opaque handle, echoed verbatim)
    String metadataLocation = restCatalog.resolveTableMetadataLocation(ident, snapHandle);
    LOG.debug(
        "Resolved pinned metadata location for {} at snapshot {}: {}",
        ident,
        snapHandle,
        metadataLocation);
    return Optional.of(metadataLocation);
  }

  /**
   * Attaches this session's reads to an externally-created snapshot (Pillar 2 — exportable
   * TxnSnapshots). The snapshot is created elsewhere (a coordinator's {@code POST
   * /transaction-snapshots}); this session merely consumes its {@code read_point}. From here every
   * {@code loadTable} resolves against that shared cutoff — read-only, no locks, no writes, no
   * local transaction. Mirrors Trino's {@code SET SESSION polaris.polaris_read_snapshot = <id>}.
   *
   * @throws IllegalStateException if a local transaction is already in progress (its own pin would
   *     conflict with the attached one — commit/rollback the local transaction first)
   */
  public void attachSnapshot(SparkSession spark, String txnSnapshot) {
    if (getConf(spark, CONF_PENDING_ISOLATION) != null) {
      throw new IllegalStateException(
          "Cannot USE SNAPSHOT while a transaction is in progress. COMMIT or ROLLBACK first.");
    }
    setConf(spark, CONF_ATTACHED_SNAPSHOT_ID, txnSnapshot);
    LOG.debug("Attached session reads to external snapshot {}", txnSnapshot);
  }

  /**
   * Detaches from an externally-created snapshot; subsequent reads see the latest committed data.
   */
  public void detachSnapshot(SparkSession spark) {
    spark.conf().unset(confKey(CONF_ATTACHED_SNAPSHOT_ID));
    LOG.debug("Detached session from external snapshot");
  }

  /**
   * True when this session is attached to an external snapshot (via {@code USE SNAPSHOT}) and is
   * NOT running its own transaction. In this mode reads are pinned but writes are disallowed — the
   * session consumes a shared read_point it does not own. {@link SparkCatalog#loadTable} uses this
   * to return a read-only static table rather than a writable pinned wrapper.
   */
  boolean isAttachedSnapshotMode(SparkSession spark) {
    return getConf(spark, CONF_PENDING_ISOLATION) == null
        && getConf(spark, CONF_ATTACHED_SNAPSHOT_ID) != null;
  }

  /**
   * Transitions the session from PENDING to ACTIVE by firing the {@code beginTransaction} REST
   * call, storing the returned txn_id / txn_token / txn_snapshot_id in Spark conf, and printing the
   * "Transaction started" status line.
   *
   * <p>This is a no-op if the session is already ACTIVE (txn_id already set). Called by both {@link
   * #resolveMetadataLocation} (first {@code loadTable}) and {@link
   * #createSubtransactionForOrchestrator} (first {@code CREATE SUBTRANSACTION FOR}), so that the
   * snapshot is pinned at the first real statement — consistent with PostgreSQL REPEATABLE READ
   * semantics.
   *
   * @throws IllegalStateException if no transaction is in progress (not even PENDING)
   */
  private void ensureTransactionStarted(SparkSession spark) {
    String pendingIsolation = getConf(spark, CONF_PENDING_ISOLATION);
    if (pendingIsolation == null) {
      throw new IllegalStateException("No active transaction. Use BEGIN first.");
    }
    if (getConf(spark, CONF_TXN_ID) != null) {
      return; // already ACTIVE
    }
    TransactionRESTResponse txn =
        restCatalog.beginTransaction(pendingIsolation, DEFAULT_LEASE_SECONDS);
    setConf(spark, CONF_TXN_ID, String.valueOf(txn.txnId()));
    setConf(spark, CONF_TXN_TOKEN, txn.txnToken());
    String snapHandle = txn.txnSnapshot();
    if (snapHandle != null) {
      setConf(spark, CONF_TXN_SNAPSHOT_ID, snapHandle);
    }
    // The txn token is the transaction's credential; it stays in session conf, never in output.
    System.out.println(
        "Transaction started  txn_id="
            + txn.txnId()
            + (snapHandle != null ? ", txn_snapshot=" + snapHandle : ", (READ_COMMITTED)"));
  }

  // -------------------------------------------------------------------------
  // Fan-out: workers (one subtransaction each) and the coordinator
  // -------------------------------------------------------------------------

  /**
   * Single-table convenience wrapper over {@link #beginWorkerSubtransaction(SparkSession, long,
   * String)}. The {@code table} argument is ignored — the worker learns every table it owns from
   * the server — and kept only so the {@code BEGIN SUBTRANSACTION <table> ...} syntax stays valid.
   */
  public void beginWorkerSubtransaction(
      SparkSession spark, long subtxnId, String subtxnToken, TableIdentifier table) {
    beginWorkerSubtransaction(spark, subtxnId, subtxnToken);
  }

  /**
   * Enters worker mode and starts a fresh attempt at the subtransaction: the server hands out the
   * attempt's branch, which is created on every table the subtransaction owns at that table's base
   * snapshot S0. The worker then reads and writes its tables on that branch, and reads other tables
   * at the transaction's snapshot. Another attempt may run at the same time; the first to commit
   * wins.
   */
  public void beginWorkerSubtransaction(SparkSession spark, long subtxnId, String subtxnToken) {
    String pending = getConf(spark, CONF_PENDING_ISOLATION);
    if (pending != null) {
      throw new IllegalStateException("Transaction already in progress. COMMIT or ROLLBACK first.");
    }
    GetSubtransactionRESTResponse info = restCatalog.getSubtransaction(subtxnId, subtxnToken);
    SubtransactionAttemptRESTResponse attempt =
        restCatalog.startSubtransactionAttempt(info.txnId(), subtxnId, subtxnToken);
    List<String> workerTables = new ArrayList<>();
    for (SubtransactionOperationRESTResponse op : info.operations()) {
      BranchStaging.createBranch(
          icebergCatalog.loadTable(TableIdentifier.parse(op.tableUuid())),
          attempt.branch(),
          op.baseSnapshotId());
      workerTables.add(op.tableUuid());
    }
    setConf(spark, CONF_PENDING_ISOLATION, DEFAULT_ISOLATION);
    setConf(spark, CONF_TXN_ID, String.valueOf(info.txnId()));
    if (info.txnSnapshot() != null) {
      setConf(spark, CONF_TXN_SNAPSHOT_ID, info.txnSnapshot());
    }
    setConf(spark, CONF_WORKER_SUBTXN_ID, String.valueOf(subtxnId));
    setConf(spark, CONF_WORKER_SUBTXN_TOKEN, subtxnToken);
    setConf(spark, CONF_WORKER_TABLES, String.join(",", workerTables));
    setConf(spark, CONF_WORKER_ATTEMPT, String.valueOf(attempt.attempt()));
    setConf(spark, CONF_WORKER_BRANCH, attempt.branch());
    System.out.println(
        "Subtransaction attempt "
            + attempt.attempt()
            + " started  (subtxn_id="
            + subtxnId
            + ", branch="
            + attempt.branch()
            + ")");
  }

  /** The branch this worker's attempt writes to, or empty outside worker mode. */
  public Optional<String> workerBranch(SparkSession spark) {
    return isWorkerMode(spark)
        ? Optional.ofNullable(getConf(spark, CONF_WORKER_BRANCH))
        : Optional.empty();
  }

  /**
   * True on the coordinator of a fan-out transaction: one that has created subtransactions (and so
   * a server-side transaction). It controls the transaction but writes no data itself.
   */
  public boolean isBranchFanOut(SparkSession spark) {
    return getConf(spark, CONF_PENDING_ISOLATION) != null
        && !isWorkerMode(spark)
        && getConf(spark, CONF_TXN_ID) != null;
  }

  private Integer workerAttempt(SparkSession spark) {
    String attempt = getConf(spark, CONF_WORKER_ATTEMPT);
    return attempt != null ? Integer.valueOf(attempt) : null;
  }

  /**
   * Commits the worker's attempt. The server freezes each table's branch head; the first attempt to
   * commit wins, and a later one is rejected (409) and its branch dropped.
   */
  public void commitWorkerSubtransaction(SparkSession spark) {
    String subtxnIdStr = getConf(spark, CONF_WORKER_SUBTXN_ID);
    if (subtxnIdStr == null) {
      throw new IllegalStateException("Not in worker mode. Use BEGIN SUBTRANSACTION first.");
    }
    String subtxnToken = getConf(spark, CONF_WORKER_SUBTXN_TOKEN);
    String txnId = getConf(spark, CONF_TXN_ID);
    try {
      restCatalog.commitSubtransaction(
          Long.parseLong(txnId), Long.parseLong(subtxnIdStr), subtxnToken, workerAttempt(spark));
    } finally {
      clearConf(spark);
    }
  }

  /**
   * Rolls the worker's attempt back: its branch is dropped and the subtransaction stays open, so it
   * can be retried, possibly by a different worker. Use {@link #abortWorkerSubtransaction} to
   * abandon it permanently.
   */
  public void rollbackWorkerSubtransaction(SparkSession spark) {
    String subtxnIdStr = getConf(spark, CONF_WORKER_SUBTXN_ID);
    if (subtxnIdStr == null) {
      throw new IllegalStateException("Not in worker mode.");
    }
    String subtxnToken = getConf(spark, CONF_WORKER_SUBTXN_TOKEN);
    String txnId = getConf(spark, CONF_TXN_ID);
    try {
      restCatalog.rollbackSubtransaction(
          Long.parseLong(txnId),
          Long.parseLong(subtxnIdStr),
          subtxnToken,
          null,
          true,
          workerAttempt(spark));
    } finally {
      clearConf(spark);
    }
  }

  /**
   * Abandons the worker's subtransaction permanently (not reopened): its branches are dropped and
   * the parent transaction skips it at commit.
   */
  public void abortWorkerSubtransaction(SparkSession spark) {
    String subtxnIdStr = getConf(spark, CONF_WORKER_SUBTXN_ID);
    if (subtxnIdStr == null) {
      throw new IllegalStateException("Not in worker mode.");
    }
    String subtxnToken = getConf(spark, CONF_WORKER_SUBTXN_TOKEN);
    String txnId = getConf(spark, CONF_TXN_ID);
    try {
      restCatalog.abortSubtransaction(
          Long.parseLong(txnId), Long.parseLong(subtxnIdStr), subtxnToken);
    } finally {
      clearConf(spark);
    }
  }

  /** Single-table convenience wrapper over {@link #createSubtransactionForOrchestrator}. */
  public SubtransactionRESTResponse createSubtransactionForOrchestrator(
      SparkSession spark, TableIdentifier table) {
    return createSubtransactionForOrchestrator(spark, Collections.singletonList(table));
  }

  /**
   * Called by coordinator SQL: {@code CREATE SUBTRANSACTION FOR <table>[, <table> ...]}. Every
   * table in {@code tables} belongs to the new subtransaction and is committed as one unit; a table
   * can belong to only one subtransaction per transaction.
   *
   * <p>If the session is still PENDING, fires {@code beginTransaction} REST first (snapshot pinned
   * at the first statement, consistent with PostgreSQL REPEATABLE READ semantics — no dummy SELECT
   * required). The response carries the subtransaction's id and token, to hand to a worker.
   */
  public SubtransactionRESTResponse createSubtransactionForOrchestrator(
      SparkSession spark, List<TableIdentifier> tables) {
    requireNoSingleSessionWrites(spark);
    if (tables == null || tables.isEmpty()) {
      throw new IllegalArgumentException("CREATE SUBTRANSACTION requires at least one table.");
    }
    ensureTransactionStarted(spark); // PENDING → ACTIVE if needed; throws if no transaction
    long txnId = Long.parseLong(getConf(spark, CONF_TXN_ID));
    String txnToken = getConf(spark, CONF_TXN_TOKEN);
    List<String> tableKeys = new ArrayList<>();
    for (TableIdentifier table : tables) {
      tableKeys.add(identToKey(table));
    }
    return restCatalog.createSubtransaction(txnId, txnToken, tableKeys, DEFAULT_LEASE_SECONDS);
  }

  /** Returns true if this session is in worker subtransaction mode. */
  public boolean isWorkerMode(SparkSession spark) {
    return getConf(spark, CONF_WORKER_SUBTXN_ID) != null;
  }

  /**
   * Returns the table keys this worker owns in the current subtransaction (used by SparkCatalog to
   * decide whether a loadTable belongs to the worker's subtransaction). Empty if not in worker
   * mode.
   */
  public List<String> getWorkerTables(SparkSession spark) {
    String tablesStr = getConf(spark, CONF_WORKER_TABLES);
    if (tablesStr == null || tablesStr.isEmpty()) {
      return Collections.emptyList();
    }
    return Arrays.asList(tablesStr.split(","));
  }

  /** Returns true if {@code ident} is one of the tables this worker's subtransaction owns. */
  public boolean isWorkerTable(SparkSession spark, TableIdentifier ident) {
    return getWorkerTables(spark).contains(identToKey(ident));
  }

  // -------------------------------------------------------------------------
  // Savepoints
  // -------------------------------------------------------------------------
  //
  // A savepoint is the branch head of each table the transaction has written, at that point.
  // ROLLBACK TO SAVEPOINT moves the branches back (one atomic multi-table commit); no server call
  // is involved. In a single-session transaction a table first written after the savepoint loses
  // its branch; in a fan-out worker every table of the subtransaction has its attempt branch from
  // BEGIN SUBTRANSACTION on, so it is only reset. COMMIT, ROLLBACK and the end of a worker's
  // attempt discard all savepoints. Semantics follow SQL / PostgreSQL: reusing a name replaces the
  // savepoint, ROLLBACK TO keeps it and discards later ones, RELEASE discards it and later ones.

  /** SAVEPOINT {@code name}. */
  public void savepoint(SparkSession spark, String name) {
    Map<TableIdentifier, Long> heads = new LinkedHashMap<>();
    String branch = savepointBranch(spark);
    for (TableIdentifier table : savepointTables(spark)) {
      heads.put(table, BranchStaging.head(icebergCatalog, table, branch));
    }
    List<String> names = new ArrayList<>(savepointNames(spark));
    if (names.remove(name)) {
      spark.conf().unset(savepointConfKey(name));
    }
    names.add(name);
    List<String> entries = new ArrayList<>();
    heads.forEach((table, head) -> entries.add(identToKey(table) + "=" + head));
    spark.conf().set(savepointConfKey(name), String.join(",", entries));
    setConf(spark, CONF_SAVEPOINTS, String.join(",", names));
    System.out.println("Savepoint created: " + name);
  }

  /** ROLLBACK TO SAVEPOINT {@code name}: undoes every write made after it; keeps the savepoint. */
  public void rollbackToSavepoint(SparkSession spark, String name) {
    List<String> names = savepointNames(spark);
    int index = requireSavepoint(spark, names, name);
    String branch = savepointBranch(spark);
    Map<TableIdentifier, Long> saved = savedHeads(spark, name);
    List<TableIdentifier> drop = new ArrayList<>();
    for (TableIdentifier table : savepointTables(spark)) {
      if (!saved.containsKey(table)) {
        drop.add(table); // single session only: first written after the savepoint
      }
    }
    BranchStaging.reset(icebergCatalog, branch, saved, drop);
    drop.forEach(table -> forgetBranchTable(spark, table));
    discardSavepoints(spark, names, index + 1);
    System.out.println("Rolled back to savepoint: " + name);
  }

  /** RELEASE SAVEPOINT {@code name}: forgets it and every later savepoint; no data changes. */
  public void releaseSavepoint(SparkSession spark, String name) {
    List<String> names = savepointNames(spark);
    discardSavepoints(spark, names, requireSavepoint(spark, names, name));
    System.out.println("Savepoint released: " + name);
  }

  /** The branch savepoints apply to; throws outside a transaction that writes. */
  private String savepointBranch(SparkSession spark) {
    if (isWorkerMode(spark)) {
      return getConf(spark, CONF_WORKER_BRANCH);
    }
    if (isBranchFanOut(spark)) {
      throw new IllegalStateException(
          "Savepoints are not supported on the coordinator of a fan-out transaction: it writes no"
              + " data. Take savepoints in the subtransaction's worker session.");
    }
    if (!isBranchMode(spark)) {
      throw new IllegalStateException(
          "Savepoints require a read-write transaction. BEGIN TRANSACTION first.");
    }
    return txnBranch(spark);
  }

  /** The tables with a branch in this transaction (a worker: every table it owns). */
  private List<TableIdentifier> savepointTables(SparkSession spark) {
    if (isWorkerMode(spark)) {
      List<TableIdentifier> tables = new ArrayList<>();
      getWorkerTables(spark).forEach(key -> tables.add(TableIdentifier.parse(key)));
      return tables;
    }
    return new ArrayList<>(branchTables(spark).keySet());
  }

  private List<String> savepointNames(SparkSession spark) {
    String namesStr = getConf(spark, CONF_SAVEPOINTS);
    return namesStr == null || namesStr.isEmpty()
        ? Collections.emptyList()
        : Arrays.asList(namesStr.split(","));
  }

  private int requireSavepoint(SparkSession spark, List<String> names, String name) {
    savepointBranch(spark); // same errors outside a writing transaction
    int index = names.indexOf(name);
    if (index < 0) {
      throw new IllegalStateException("Savepoint not found: " + name);
    }
    return index;
  }

  private Map<TableIdentifier, Long> savedHeads(SparkSession spark, String name) {
    Map<TableIdentifier, Long> heads = new LinkedHashMap<>();
    String entries = spark.conf().getOption(savepointConfKey(name)).getOrElse(() -> "");
    if (!entries.isEmpty()) {
      for (String entry : entries.split(",")) {
        int eq = entry.lastIndexOf('=');
        heads.put(
            TableIdentifier.parse(entry.substring(0, eq)), Long.valueOf(entry.substring(eq + 1)));
      }
    }
    return heads;
  }

  /** Discards the savepoints from position {@code from} on. */
  private void discardSavepoints(SparkSession spark, List<String> names, int from) {
    for (String name : names.subList(from, names.size())) {
      spark.conf().unset(savepointConfKey(name));
    }
    setConf(spark, CONF_SAVEPOINTS, String.join(",", names.subList(0, from)));
  }

  /** Removes a table whose staging branch was dropped from the transaction's branch tables. */
  private void forgetBranchTable(SparkSession spark, TableIdentifier table) {
    String tableKey = identToKey(table);
    List<String> keys =
        new ArrayList<>(Arrays.asList(getConf(spark, CONF_BRANCH_TABLES).split(",")));
    keys.remove(tableKey);
    spark.conf().unset(branchS0ConfKey(tableKey));
    setConf(spark, CONF_BRANCH_TABLES, String.join(",", keys));
  }

  private String savepointConfKey(String name) {
    return "spark.sql.catalog." + catalogName + ".active_savepoint." + name;
  }

  // -------------------------------------------------------------------------
  // Session conf helpers
  // -------------------------------------------------------------------------

  /** Converts a TableIdentifier to a stable string key for use in conf entries. */
  static String identToKey(TableIdentifier ident) {
    String[] levels = ident.namespace().levels();
    if (levels.length == 0) {
      return ident.name();
    }
    return String.join(".", levels) + "." + ident.name();
  }

  private String confKey(String template) {
    return String.format(template, catalogName);
  }

  // Package-private for tests and SparkCatalog
  String getConf(SparkSession spark, String template) {
    return spark.conf().getOption(confKey(template)).getOrElse(() -> null);
  }

  private void setConf(SparkSession spark, String template, String value) {
    spark.conf().set(confKey(template), value);
  }

  private void clearConf(SparkSession spark) {
    discardSavepoints(spark, savepointNames(spark), 0);
    spark.conf().unset(confKey(CONF_SAVEPOINTS));
    String branchTablesStr = getConf(spark, CONF_BRANCH_TABLES);
    if (branchTablesStr != null && !branchTablesStr.isEmpty()) {
      for (String tableKey : branchTablesStr.split(",")) {
        spark.conf().unset(branchS0ConfKey(tableKey));
      }
    }
    spark.conf().unset(confKey(CONF_BRANCH_TABLES));
    spark.conf().unset(confKey(CONF_TXN_BRANCH));
    spark.conf().unset(confKey(CONF_WORKER_ATTEMPT));
    spark.conf().unset(confKey(CONF_WORKER_BRANCH));
    spark.conf().unset(confKey(CONF_PENDING_ISOLATION));
    spark.conf().unset(confKey(CONF_TXN_ID));
    spark.conf().unset(confKey(CONF_TXN_TOKEN));
    spark.conf().unset(confKey(CONF_TXN_SNAPSHOT_ID));
    spark.conf().unset(confKey(CONF_READ_ONLY));
    spark.conf().unset(confKey(CONF_ATTACHED_SNAPSHOT_ID));
    spark.conf().unset(confKey(CONF_WORKER_SUBTXN_ID));
    spark.conf().unset(confKey(CONF_WORKER_SUBTXN_TOKEN));
    spark.conf().unset(confKey(CONF_WORKER_TABLES));
  }
}
