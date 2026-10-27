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
package org.apache.polaris.service.transaction;

import jakarta.annotation.Nullable;
import jakarta.ws.rs.BadRequestException;
import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.NotFoundException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.polaris.persistence.relational.jdbc.JdbcTransactionPersistence;
import org.apache.polaris.persistence.relational.jdbc.JdbcTransactionPersistence.BranchHead;
import org.apache.polaris.persistence.relational.jdbc.JdbcTransactionPersistence.BranchOp;
import org.apache.polaris.persistence.relational.jdbc.JdbcTransactionPersistence.CommittedTableSnapshotRow;
import org.apache.polaris.persistence.relational.jdbc.JdbcTransactionPersistence.OperationRow;
import org.apache.polaris.persistence.relational.jdbc.JdbcTransactionPersistence.TransactionRow;
import org.apache.polaris.persistence.relational.jdbc.JdbcTransactionPersistence.TxnSnapshotRow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Core business logic for the multi-table transaction extension.
 *
 * <p>Manages the full transaction lifecycle:
 *
 * <ol>
 *   <li>{@link #createTransactionSnapshot} — acquire a read-only consistency handle
 *   <li>{@link #beginTransaction} — start a write transaction (also acquires a TxnSnapshot for
 *       REPEATABLE_READ)
 *   <li>{@link #createSubtransaction} — a unit of work over one or more tables (no locks; one owner
 *       per table)
 *   <li>{@link #startSubtransactionAttempt} / {@link #commitSubtransactionAttempt} — each attempt
 *       writes on its own branch; the first attempt to commit wins
 *   <li>{@link #prepareBranchPublish} — what the parent COMMIT publishes, atomically
 *   <li>{@link #abortTransaction} — mark ABORTED
 * </ol>
 */
public class TransactionService {

  private static final Logger LOGGER = LoggerFactory.getLogger(TransactionService.class);

  private static final int DEFAULT_TXN_LEASE_SECONDS = 3600;
  private static final int DEFAULT_SNAPSHOT_LEASE_SECONDS = 300;
  private static final SecureRandom SECURE_RANDOM = new SecureRandom();

  private final JdbcTransactionPersistence persistence;

  public TransactionService(JdbcTransactionPersistence persistence) {
    this.persistence = persistence;
  }

  // ---------------------------------------------------------------------------
  // TxnSnapshot (read-only consistency handles)
  // ---------------------------------------------------------------------------

  /** A newly minted standalone read snapshot: an opaque handle plus its captured read point. */
  public record MintedSnapshot(String handle, long readPoint) {}

  /**
   * Acquires a new read-consistent snapshot for standalone (non-transactional) reads. Captures a
   * single {@code read_point} (a commit-order cutoff) atomically and mints an opaque handle
   * carrying it, giving the caller a pinned view across all subsequent {@code
   * loadTable?txn_snapshot=X} calls.
   *
   * <p>No {@code txn_snapshots} row is inserted: the handle is self-describing and is reclaimed by
   * the reaper's time-based {@code read_floor} once its lease elapses. {@code leaseSeconds} is
   * accepted for API symmetry but is not persisted — retention is governed globally by the reaper's
   * configured lease.
   */
  public MintedSnapshot createTransactionSnapshot(int leaseSeconds) throws SQLException {
    long readPoint = persistence.captureReadPoint();
    String handle = TxnSnapshotHandle.encode(readPoint);
    LOGGER.debug(
        "TxnSnapshot minted (handle-only): read_point={} requested_lease_seconds={}",
        readPoint,
        leaseSeconds);
    return new MintedSnapshot(handle, readPoint);
  }

  public TxnSnapshotRow getTransactionSnapshot(long txnSnapshotId) throws SQLException {
    return persistence
        .findTxnSnapshot(txnSnapshotId)
        .orElseThrow(
            () -> new NotFoundException("Transaction snapshot not found: " + txnSnapshotId));
  }

  /**
   * Derives the opaque read-point handle for a write-linked snapshot row so a response can carry
   * the uniform string read wire ({@code txn_snapshot}) alongside the numeric {@code
   * txn_snapshot_id}. The write path keeps its live row; this only re-expresses that row's read
   * point as a handle a client can echo on {@code loadTable?txn_snapshot=X}. Returns {@code null}
   * when {@code snapId} is {@code null} (e.g. a READ_COMMITTED transaction has no pinned snapshot).
   */
  public String encodeHandleForSnapshot(Long snapId) throws SQLException {
    if (snapId == null) {
      return null;
    }
    TxnSnapshotRow row = getTransactionSnapshot(snapId);
    return TxnSnapshotHandle.encode(row.readPoint());
  }

  /** Encodes a handle directly from a snapshot row, without a lookup. */
  public String encodeHandleForSnapshot(TxnSnapshotRow row) {
    return TxnSnapshotHandle.encode(row.readPoint());
  }

  public void releaseTransactionSnapshot(long txnSnapshotId) throws SQLException {
    TxnSnapshotRow existing =
        persistence
            .findTxnSnapshot(txnSnapshotId)
            .orElseThrow(
                () -> new NotFoundException("Transaction snapshot not found: " + txnSnapshotId));
    persistence.releaseTxnSnapshot(txnSnapshotId);
    LOGGER.debug("TxnSnapshot released: id={}", existing.txnSnapshotId());
  }

  public TxnSnapshotRow renewTransactionSnapshot(long txnSnapshotId, int leaseSeconds)
      throws SQLException {
    TxnSnapshotRow snap = getTransactionSnapshot(txnSnapshotId);
    if (snap.releasedAt() != null) {
      throw new BadRequestException("Cannot renew a released snapshot: " + txnSnapshotId);
    }
    int effective = leaseSeconds > 0 ? leaseSeconds : DEFAULT_SNAPSHOT_LEASE_SECONDS;
    persistence.renewTxnSnapshot(txnSnapshotId, Instant.now().plus(effective, ChronoUnit.SECONDS));
    return persistence
        .findTxnSnapshot(txnSnapshotId)
        .orElseThrow(() -> new IllegalStateException("TxnSnapshot missing after renew"));
  }

  // ---------------------------------------------------------------------------
  // Transactions (write lifecycle)
  // ---------------------------------------------------------------------------

  /**
   * Begins a new multi-table write transaction. For REPEATABLE_READ, a TxnSnapshot is captured
   * atomically at BEGIN time (analogous to PostgreSQL's snapshot at {@code BEGIN TRANSACTION
   * ISOLATION LEVEL REPEATABLE READ}).
   *
   * @return the newly created {@link TransactionRow} with {@code txnToken} populated
   */
  public TransactionRow beginTransaction(String isolation, int leaseSeconds, String ownerPrincipal)
      throws SQLException {
    long txnId = persistence.nextTxnId();
    String txnToken = generateToken();
    int effective = leaseSeconds > 0 ? leaseSeconds : DEFAULT_TXN_LEASE_SECONDS;
    Instant now = Instant.now();
    Instant expiresAt = now.plus(effective, ChronoUnit.SECONDS);

    // A linked txn_snapshots row is created for REPEATABLE_READ so the orchestrator can use
    // txn_snapshot_id for consistent reads (loadTable?txn_snapshot_id=X) with the same pinned view.
    // Its read_point is captured inside beginTransactionAtomically on the same connection.
    Long linkedTxnSnapshotId = null;
    TxnSnapshotRow snapRow = null;
    if ("REPEATABLE_READ".equalsIgnoreCase(isolation)) {
      long snapId = persistence.nextTxnId();
      snapRow =
          new TxnSnapshotRow(
              snapId,
              persistence.getRealmId(),
              persistence.getCatalogId(),
              // read_point is (re)captured atomically on the insert connection; this value is
              // unused.
              0L,
              now,
              expiresAt,
              null);
      linkedTxnSnapshotId = snapId;
    }

    TransactionRow row =
        new TransactionRow(
            txnId,
            null,
            persistence.getRealmId(),
            persistence.getCatalogId(),
            txnToken,
            ownerPrincipal,
            JdbcTransactionPersistence.TXN_STATUS_IN_PROGRESS,
            isolation != null ? isolation : "REPEATABLE_READ",
            linkedTxnSnapshotId,
            now,
            expiresAt,
            (Instant) null);

    // Persist the transaction and its optional linked snapshot in ONE database transaction on one
    // pooled connection, instead of three autocommit round-trips (captureReadPoint +
    // insertTxnSnapshot + insertTransaction). Keeps BEGIN from tripling its draw on the connection
    // pool under write concurrency. Read-only transactions never reach this path (the Spark client
    // mints a stateless read handle instead), so this optimizes the write BEGIN specifically.
    TxnSnapshotRow snapshot = persistence.beginTransactionAtomically(row, snapRow);
    LOGGER.info(
        "Transaction started: txn_id={} isolation={} owner={} read_point={} expires={}",
        txnId,
        row.isolation(),
        ownerPrincipal,
        snapshot != null ? snapshot.readPoint() : "latest",
        expiresAt);
    return row;
  }

  public TransactionRow getTransaction(long txnId) throws SQLException {
    return persistence
        .findTransaction(txnId)
        .orElseThrow(() -> new NotFoundException("Transaction not found: " + txnId));
  }

  public void abortTransaction(long txnId, String txnToken) throws SQLException {
    TransactionRow txn = validateTxnToken(txnId, txnToken);
    if (txn.status() == JdbcTransactionPersistence.TXN_STATUS_COMMITTED) {
      throw new BadRequestException("Transaction already committed: " + txnId);
    }
    persistence.updateTransactionStatus(txnId, JdbcTransactionPersistence.TXN_STATUS_ABORTED);
    releaseTxnSnapshot(txn);
    LOGGER.info("Transaction aborted: txn_id={}", txnId);
  }

  /**
   * Whether the transaction has already committed, so a repeated COMMIT (for example after a lost
   * response) can return success instead of failing.
   */
  public boolean isCommitted(long txnId, String txnToken) throws SQLException {
    return validateTxnToken(txnId, txnToken).status()
        == JdbcTransactionPersistence.TXN_STATUS_COMMITTED;
  }

  public TransactionRow renewTransaction(long txnId, String txnToken, int leaseSeconds)
      throws SQLException {
    validateTxnToken(txnId, txnToken);
    int effective = leaseSeconds > 0 ? leaseSeconds : DEFAULT_TXN_LEASE_SECONDS;
    persistence.renewTransaction(txnId, Instant.now().plus(effective, ChronoUnit.SECONDS));
    return persistence.findTransaction(txnId).orElseThrow();
  }

  // ---------------------------------------------------------------------------
  // Subtransactions
  // ---------------------------------------------------------------------------

  /** One table of a subtransaction: its base snapshot S0 (null: none) and CTS entity id. */
  public record SubtxnTableSpec(
      String tableUuid, @Nullable Long baseSnapshotId, @Nullable String tableEntityId) {}

  /**
   * A subtransaction plus its per-table child operations. Returned by {@link
   * #createSubtransaction}; the client (or a retrying worker) uses {@code subtxnToken} to start
   * attempts, each writing every table of the subtransaction on its own branch.
   */
  public record SubtxnInfo(
      JdbcTransactionPersistence.SubtxnRow subtxn,
      List<OperationRow> operations,
      @Nullable Long parentTxnSnapshotId) {}

  /**
   * Rolls a subtransaction back. With {@code reopenForRetry} it stays OPEN, so another attempt
   * (possibly by a different worker) can run; otherwise it becomes ABORTED for good and the parent
   * COMMIT skips it. The caller drops the attempt branch(es). Other subtransactions are untouched.
   *
   * <p>Accepts either the subtransaction token or the parent txn token (orchestrator-driven
   * rollback).
   */
  public void rollbackSubtransaction(
      long txnId, long subtxnId, String subtxnToken, String txnToken, boolean reopenForRetry)
      throws SQLException {
    JdbcTransactionPersistence.SubtxnRow subtxn;
    if (subtxnToken != null && !subtxnToken.isBlank()) {
      subtxn = validateSubtxnToken(subtxnId, subtxnToken);
    } else {
      validateTxnToken(txnId, txnToken);
      subtxn =
          persistence
              .findSubtxn(subtxnId)
              .orElseThrow(() -> new NotFoundException("Subtransaction not found: " + subtxnId));
    }
    if (subtxn.txnId() != txnId) {
      throw new BadRequestException(
          "Subtransaction " + subtxnId + " does not belong to transaction " + txnId);
    }
    // Only an OPEN subtransaction can be rolled back or aborted. A STAGED subtransaction has
    // already been committed by its (winning) attempt and is waiting for the parent's publish;
    // aborting it here would discard the winner's branch. This is exactly the concurrent-worker
    // case: a loser that reacts to losing by issuing ROLLBACK/ABORT would silently revert the
    // winner. Reject up front — before abortSubtxn mutates anything. The loser's client still
    // resets
    // its own session (clearConf runs in its finally), so it becomes usable again without damaging
    // the subtransaction. An ABORTED subtransaction is already terminal: repeating the abort
    // succeeds, reopening it does not.
    if (subtxn.status() == JdbcTransactionPersistence.SUBTXN_STATUS_ABORTED && !reopenForRetry) {
      LOGGER.debug("Subtransaction already aborted: subtxn_id={}", subtxnId);
      return;
    }
    if (subtxn.status() != JdbcTransactionPersistence.SUBTXN_STATUS_OPEN) {
      throw new BadRequestException(
          "Subtransaction "
              + subtxnId
              + " is not OPEN (status="
              + subtxn.status()
              + "); it cannot be rolled back or aborted. A STAGED subtransaction was already committed"
              + " by another worker and will be applied when the parent transaction commits.");
    }

    // An attempt's work lives only on its own branch (dropped by the caller), so a retry needs
    // nothing reset here. Reopen = stay OPEN for the next attempt; otherwise the subtransaction
    // becomes ABORTED for good and the parent COMMIT skips it.
    if (!reopenForRetry) {
      persistence.abortSubtxn(subtxnId);
    }
    LOGGER.info("Subtransaction rolled back: subtxn_id={} reopened={}", subtxnId, reopenForRetry);
  }

  private JdbcTransactionPersistence.SubtxnRow validateSubtxnToken(
      long subtxnId, String subtxnToken) throws SQLException {
    JdbcTransactionPersistence.SubtxnRow subtxn =
        persistence
            .findSubtxn(subtxnId)
            .orElseThrow(() -> new NotFoundException("Subtransaction not found: " + subtxnId));
    if (!tokenMatches(subtxn.subtxnToken(), subtxnToken)) {
      throw new ForbiddenException("Invalid subtxn_token for subtransaction " + subtxnId);
    }
    return subtxn;
  }

  /**
   * Looks up a subtransaction by id + token, returning the subtransaction row and its per-table
   * operations. Used by {@code getSubtransaction} so a worker can see every table it owns and its
   * base snapshot.
   */
  public SubtxnInfo getSubtransactionInfo(long subtxnId, String subtxnToken) throws SQLException {
    JdbcTransactionPersistence.SubtxnRow subtxn = validateSubtxnToken(subtxnId, subtxnToken);
    // Only an OPEN subtransaction is resumable. Re-beginning a STAGED (already committed) or
    // ABORTED
    // subtransaction is a client mistake: commitSubtransaction would reject the eventual write
    // anyway (it guards status == OPEN), but by then beginWorkerSubtransaction has already set the
    // worker's full session state (txn_id, pinned snapshot id, worker keys). That state then
    // outlives the failed write and poisons every subsequent read against a released snapshot. Fail
    // the resume up front, before any session state is set, so the worker session stays clean.
    if (subtxn.status() != JdbcTransactionPersistence.SUBTXN_STATUS_OPEN) {
      throw new BadRequestException(
          "Subtransaction "
              + subtxnId
              + " is not OPEN (status="
              + subtxn.status()
              + "); it cannot be resumed. ROLLBACK SUBTRANSACTION to retry it, or start a new one.");
    }
    Long parentSnapshotId =
        persistence.findTransaction(subtxn.txnId()).map(TransactionRow::txnSnapshotId).orElse(null);
    return new SubtxnInfo(subtxn, persistence.findOperationsForSubtxn(subtxnId), parentSnapshotId);
  }

  /**
   * Extends a subtransaction's lease. The lease is tracked on the subtransaction row; renewing
   * bumps its {@code expires_at} (and the parent transaction's, so the whole group stays live).
   */
  public SubtxnInfo renewSubtransaction(
      long txnId, long subtxnId, String subtxnToken, int leaseSeconds) throws SQLException {
    JdbcTransactionPersistence.SubtxnRow subtxn = validateSubtxnToken(subtxnId, subtxnToken);
    if (subtxn.txnId() != txnId) {
      throw new BadRequestException(
          "Subtransaction " + subtxnId + " does not belong to transaction " + txnId);
    }
    int effective = leaseSeconds > 0 ? leaseSeconds : DEFAULT_TXN_LEASE_SECONDS;
    Instant expiresAt = Instant.now().plus(effective, ChronoUnit.SECONDS);
    persistence.renewSubtxn(subtxnId, expiresAt);
    persistence.renewTransaction(txnId, expiresAt);
    Long parentSnapshotId =
        persistence.findTransaction(txnId).map(TransactionRow::txnSnapshotId).orElse(null);
    return new SubtxnInfo(
        persistence.findSubtxn(subtxnId).orElseThrow(),
        persistence.findOperationsForSubtxn(subtxnId),
        parentSnapshotId);
  }

  // ---------------------------------------------------------------------------
  // Attempts and publish
  //
  // Each attempt at a subtransaction writes to its own Iceberg branch created at the table's base
  // snapshot S0; the first attempt to commit is the subtransaction's result (like a task attempt in
  // Spark's output committer). No locks: at most one subtransaction owns a table per
  // transaction, and the parent COMMIT fast-forwards each table's main to the winning attempt's
  // frozen head in one atomic multi-table commit.
  // ---------------------------------------------------------------------------

  /** Thrown when a table is already owned by another live subtransaction (HTTP 409). */
  public static class TableAlreadyOwnedException extends RuntimeException {
    public TableAlreadyOwnedException(String message) {
      super(message);
    }
  }

  /** A started attempt: the branch its writes go to on every table of the subtransaction. */
  public record AttemptInfo(long subtxnId, int attempt, String branch) {}

  /**
   * What the parent COMMIT publishes: every table's winning branch and frozen head, plus every
   * attempt branch of the transaction (winners included) to drop afterwards.
   */
  public record BranchPublishPlan(
      List<BranchOp> winners, Map<String, Set<String>> branchesByTable) {}

  /**
   * The branch of {@code attempt}. Opaque and not guessable without the subtransaction token, yet
   * reproducible by the server, so attempts need no row of their own.
   */
  public static String attemptBranchName(String subtxnToken, int attempt) {
    try {
      byte[] digest =
          MessageDigest.getInstance("SHA-256")
              .digest((subtxnToken + ":" + attempt).getBytes(StandardCharsets.UTF_8));
      return "txn_" + HexFormat.of().formatHex(digest).substring(0, 16);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * Creates a subtransaction: one operation per table carrying its base snapshot (S0, resolved by
   * the caller at the transaction's read point). No locks are taken. A table already owned by
   * another live subtransaction of this transaction is refused.
   */
  public SubtxnInfo createSubtransaction(
      long txnId, String txnToken, String name, int leaseSeconds, List<SubtxnTableSpec> tables)
      throws SQLException {
    TransactionRow txn = validateTxnToken(txnId, txnToken);
    requireInProgress(txn);
    if (tables == null || tables.isEmpty()) {
      throw new BadRequestException("A subtransaction must reference at least one table");
    }
    for (SubtxnTableSpec t : tables) {
      if (persistence.isTableOwned(txnId, t.tableUuid())) {
        throw new TableAlreadyOwnedException(
            "Table "
                + t.tableUuid()
                + " is already owned by another subtransaction of txn "
                + txnId);
      }
    }

    long subtxnId = persistence.nextTxnId();
    int effective = leaseSeconds > 0 ? leaseSeconds : DEFAULT_TXN_LEASE_SECONDS;
    Instant now = Instant.now();
    Instant expiresAt = now.plus(effective, ChronoUnit.SECONDS);
    persistence.insertSubtxn(
        new JdbcTransactionPersistence.SubtxnRow(
            subtxnId,
            txnId,
            persistence.getRealmId(),
            persistence.getCatalogId(),
            name,
            generateToken(),
            JdbcTransactionPersistence.SUBTXN_STATUS_OPEN,
            1,
            now,
            expiresAt,
            null));

    List<OperationRow> ops = new ArrayList<>(tables.size());
    try {
      for (SubtxnTableSpec t : tables) {
        OperationRow op =
            new OperationRow(
                persistence.nextTxnId(),
                txnId,
                subtxnId,
                persistence.getRealmId(),
                persistence.getCatalogId(),
                t.tableUuid(),
                t.tableEntityId(),
                t.baseSnapshotId(),
                JdbcTransactionPersistence.OP_STATUS_IN_PROGRESS,
                null,
                null,
                now,
                expiresAt,
                null);
        persistence.insertOperation(op);
        ops.add(op);
      }
    } catch (SQLException e) {
      persistence.abortSubtxn(subtxnId);
      if ("23505".equals(e.getSQLState())) { // unique violation on idx_ops_owner
        throw new TableAlreadyOwnedException(
            "A table of this subtransaction is already owned by another subtransaction: "
                + e.getMessage());
      }
      throw e;
    }
    LOGGER.info(
        "Subtransaction created: subtxn_id={} txn_id={} tables={}",
        subtxnId,
        txnId,
        tables.stream().map(SubtxnTableSpec::tableUuid).toList());
    return new SubtxnInfo(persistence.findSubtxn(subtxnId).orElseThrow(), ops, txn.txnSnapshotId());
  }

  /** The operations (one per table) of a subtransaction. */
  public List<BranchOp> branchOpsForSubtransaction(long txnId, long subtxnId) throws SQLException {
    return persistence.findBranchOps(txnId).stream()
        .filter(op -> op.subtxnId() == subtxnId)
        .toList();
  }

  /**
   * {@link #branchOpsForSubtransaction(long, long)}, for the holder of the subtransaction token.
   */
  public List<BranchOp> branchOpsForSubtransaction(long txnId, long subtxnId, String subtxnToken)
      throws SQLException {
    validateSubtxnToken(subtxnId, subtxnToken);
    return branchOpsForSubtransaction(txnId, subtxnId);
  }

  /**
   * Starts a fresh attempt at an OPEN subtransaction. Several attempts may run at once; the first
   * to commit wins.
   */
  public AttemptInfo startSubtransactionAttempt(long txnId, long subtxnId, String subtxnToken)
      throws SQLException {
    JdbcTransactionPersistence.SubtxnRow subtxn = validateSubtxnToken(subtxnId, subtxnToken);
    if (subtxn.txnId() != txnId) {
      throw new BadRequestException(
          "Subtransaction " + subtxnId + " does not belong to transaction " + txnId);
    }
    int attempt =
        persistence
            .startSubtxnAttempt(subtxnId)
            .orElseThrow(() ->
                new BadRequestException(
                    "Subtransaction "
                        + subtxnId
                        + " is not OPEN; no new attempt can start (it was committed or"
                        + " aborted)"));
    String branch = attemptBranchName(subtxnToken, attempt);
    LOGGER.info(
        "Subtransaction attempt started: subtxn_id={} attempt={} branch={}",
        subtxnId,
        attempt,
        branch);
    return new AttemptInfo(subtxnId, attempt, branch);
  }

  /**
   * Commits one attempt of a subtransaction with each table's frozen branch head. Returns false if
   * another attempt already won (or the subtransaction is no longer OPEN).
   */
  public boolean commitSubtransactionAttempt(
      long txnId, long subtxnId, String subtxnToken, int attempt, List<BranchHead> heads)
      throws SQLException {
    JdbcTransactionPersistence.SubtxnRow subtxn = validateSubtxnToken(subtxnId, subtxnToken);
    if (subtxn.txnId() != txnId) {
      throw new BadRequestException(
          "Subtransaction " + subtxnId + " does not belong to transaction " + txnId);
    }
    if (attempt < 2 || attempt > subtxn.attempt()) {
      throw new BadRequestException(
          "Subtransaction " + subtxnId + " has no attempt " + attempt + " (start one first)");
    }
    boolean won = persistence.stageBranchSubtxn(subtxnId, heads);
    if (!won && committedByAttempt(txnId, subtxnId, subtxnToken, attempt)) {
      // This attempt already won: the request is a repeat (for example after a lost response).
      LOGGER.debug(
          "Subtransaction attempt already committed: subtxn_id={} attempt={}", subtxnId, attempt);
      return true;
    }
    LOGGER.info(
        "Subtransaction attempt {}: subtxn_id={} attempt={}",
        won ? "committed" : "lost (another attempt won)",
        subtxnId,
        attempt);
    return won;
  }

  /**
   * Whether {@code attempt} is the attempt whose branch the subtransaction recorded as its result.
   */
  private boolean committedByAttempt(long txnId, long subtxnId, String subtxnToken, int attempt)
      throws SQLException {
    String branch = attemptBranchName(subtxnToken, attempt);
    return persistence.findBranchOps(txnId).stream()
        .filter(op -> op.subtxnId() == subtxnId)
        .anyMatch(op ->
            op.subtxnStatus() == JdbcTransactionPersistence.SUBTXN_STATUS_STAGED
                && branch.equals(op.branchName()));
  }

  /**
   * Validates that the parent can commit and returns what to publish: no subtransaction may still
   * be OPEN; ABORTED subtransactions are skipped.
   */
  public BranchPublishPlan prepareBranchPublish(long txnId, String txnToken) throws SQLException {
    TransactionRow txn = validateTxnToken(txnId, txnToken);
    requireInProgress(txn);
    List<BranchOp> ops = persistence.findBranchOps(txnId);
    long open =
        ops.stream()
            .filter(op -> op.subtxnStatus() == JdbcTransactionPersistence.SUBTXN_STATUS_OPEN)
            .map(BranchOp::subtxnId)
            .distinct()
            .count();
    if (open > 0) {
      throw new BadRequestException(
          open
              + " subtransaction(s) of txn "
              + txnId
              + " are still IN_PROGRESS. Commit or roll them back before committing the"
              + " transaction.");
    }
    List<BranchOp> winners =
        ops.stream()
            .filter(op -> op.subtxnStatus() == JdbcTransactionPersistence.SUBTXN_STATUS_STAGED)
            .filter(op -> op.opStatus() == JdbcTransactionPersistence.OP_STATUS_COMMITTED)
            .toList();
    return new BranchPublishPlan(winners, attemptBranchesByTable(ops));
  }

  /** Every attempt branch the transaction may have created, per table (for cleanup). */
  public Map<String, Set<String>> branchesForCleanup(long txnId) throws SQLException {
    return attemptBranchesByTable(persistence.findBranchOps(txnId));
  }

  private static Map<String, Set<String>> attemptBranchesByTable(List<BranchOp> ops) {
    Map<String, Set<String>> byTable = new LinkedHashMap<>();
    for (BranchOp op : ops) {
      Set<String> branches = byTable.computeIfAbsent(op.tableUuid(), k -> new LinkedHashSet<>());
      for (int attempt = 2; attempt <= op.subtxnAttempt(); attempt++) {
        branches.add(attemptBranchName(op.subtxnToken(), attempt));
      }
    }
    return byTable;
  }

  /**
   * Thrown by {@link #prepareCommit} when a non-APPEND subtransaction detects a concurrent write.
   */
  public static class SerializationFailureException extends RuntimeException {
    public SerializationFailureException(String message) {
      super(message);
    }
  }

  /**
   * Marks the transaction COMMITTED. Called by the adapter after it has successfully persisted
   * entity updates and inserted {@code committed_table_snapshots} rows.
   */
  public void finalizeCommit(long txnId) throws SQLException {
    TransactionRow txn = getTransaction(txnId);
    persistence.updateTransactionStatus(txnId, JdbcTransactionPersistence.TXN_STATUS_COMMITTED);
    releaseTxnSnapshot(txn);
    LOGGER.info("Transaction committed: txn_id={}", txnId);
  }

  /** Releases the linked {@code txn_snapshots} row when a transaction terminates. */
  private void releaseTxnSnapshot(TransactionRow txn) {
    if (txn.txnSnapshotId() == null) {
      return;
    }
    try {
      persistence.releaseTxnSnapshot(txn.txnSnapshotId());
    } catch (Exception e) {
      LOGGER.warn(
          "Failed to release txn_snapshots row {} for transaction {}: {}",
          txn.txnSnapshotId(),
          txn.txnId(),
          e.getMessage());
    }
  }

  // ---------------------------------------------------------------------------
  // Snapshot resolution (loadTable with txn_snapshot_id)
  // ---------------------------------------------------------------------------

  /** Why a read point found no version of a table (see {@link #explainResolutionMiss}). */
  public enum ResolutionMiss {
    /** The table's first recorded commit is after the read point: it did not exist yet. */
    NOT_CREATED_YET,
    /** The read point is below the purge watermark: its history may be gone (too old). */
    TOO_OLD,
    /** No commit of the table is recorded at all: the bookkeeping is inconsistent. */
    NO_HISTORY
  }

  /**
   * Explains why {@link #resolveTableMetadataLocation} found nothing, so the read fails closed
   * instead of falling back to the latest version. Purging only removes rows below a read point
   * older than the watermark, so a miss at or above the watermark means the table was created after
   * the read point.
   */
  public ResolutionMiss explainResolutionMiss(String tableUuid, String handle) throws SQLException {
    if (!persistence.hasCommittedTableSnapshot(tableUuid)) {
      return ResolutionMiss.NO_HISTORY;
    }
    long readPoint = TxnSnapshotHandle.decode(handle).readPoint();
    return readPoint < persistence.getWatermark()
        ? ResolutionMiss.TOO_OLD
        : ResolutionMiss.NOT_CREATED_YET;
  }

  /**
   * Resolves the metadata location for {@code tableUuid} as visible under the opaque read-point
   * {@code handle} (standalone read path). The handle is decoded fail-closed: a malformed handle
   * throws {@link BadRequestException} rather than falling back to the latest state. Returns {@link
   * Optional#empty()} if the table had no commits visible at the handle's read point.
   *
   * <p>The handle's read point is authoritative; there is no server row to look up, and the lease
   * is enforced globally by the reaper's {@code read_floor} GC (a handle whose read point has been
   * purged resolves to {@link Optional#empty()} → the caller surfaces a fail-closed 404).
   */
  public Optional<String> resolveTableMetadataLocation(String tableUuid, String handle)
      throws SQLException {
    TxnSnapshotHandle.Payload payload = TxnSnapshotHandle.decode(handle);
    return persistence
        .resolveTableSnapshot(tableUuid, payload.readPoint())
        .map(CommittedTableSnapshotRow::metadataLocation);
  }

  /**
   * Resolves the metadata location for {@code tableUuid} as visible under a write-linked snapshot
   * row (REPEATABLE_READ transaction baseline). Unlike the standalone read path this consults the
   * live {@code txn_snapshots} row: the write path owns that row (it is revocable and abortable),
   * and its expiry/release is meaningful. Returns {@link Optional#empty()} if the table had no
   * commits visible under the row's read point.
   */
  public Optional<String> resolveTableMetadataLocationByRow(String tableUuid, long txnSnapshotId)
      throws SQLException {
    TxnSnapshotRow snap =
        persistence
            .findTxnSnapshot(txnSnapshotId)
            .orElseThrow(
                () -> new NotFoundException("Transaction snapshot not found: " + txnSnapshotId));
    if (snap.releasedAt() != null || snap.expiresAt().isBefore(Instant.now())) {
      throw new BadRequestException(
          "Transaction snapshot " + txnSnapshotId + " has expired or been released");
    }
    return persistence
        .resolveTableSnapshot(tableUuid, snap)
        .map(CommittedTableSnapshotRow::metadataLocation);
  }

  // ---------------------------------------------------------------------------
  // Internal helpers
  // ---------------------------------------------------------------------------

  private TransactionRow validateTxnToken(long txnId, String txnToken) throws SQLException {
    TransactionRow txn = getTransaction(txnId);
    if (!tokenMatches(txn.txnToken(), txnToken)) {
      throw new ForbiddenException("Invalid txn_token for transaction " + txnId);
    }
    return txn;
  }

  private static void requireInProgress(TransactionRow txn) {
    if (txn.status() != JdbcTransactionPersistence.TXN_STATUS_IN_PROGRESS) {
      throw new BadRequestException(
          "Transaction " + txn.txnId() + " is not IN_PROGRESS (status=" + txn.status() + ")");
    }
    if (txn.expiresAt().isBefore(Instant.now())) {
      throw new BadRequestException("Transaction " + txn.txnId() + " has expired");
    }
  }

  /** Compares a stored token with a presented one in constant time, so timing reveals nothing. */
  private static boolean tokenMatches(String expected, String presented) {
    return presented != null
        && MessageDigest.isEqual(
            expected.getBytes(StandardCharsets.UTF_8), presented.getBytes(StandardCharsets.UTF_8));
  }

  private static String generateToken() {
    byte[] bytes = new byte[32];
    SECURE_RANDOM.nextBytes(bytes);
    return HexFormat.of().formatHex(bytes);
  }
}
