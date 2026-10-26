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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.ws.rs.BadRequestException;
import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.NotFoundException;
import java.io.InputStream;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.apache.polaris.persistence.relational.jdbc.DatabaseType;
import org.apache.polaris.persistence.relational.jdbc.DatasourceOperations;
import org.apache.polaris.persistence.relational.jdbc.JdbcTransactionPersistence;
import org.apache.polaris.persistence.relational.jdbc.RelationalJdbcConfiguration;
import org.h2.jdbcx.JdbcConnectionPool;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests the {@link TransactionService} state machine using an in-memory H2 database: transaction
 * lifecycle, the linked read snapshot, and subtransaction attempts (each attempt on its own branch;
 * the first attempt to commit wins; one subtransaction per table).
 */
class TransactionServiceUnitTest {

  private static final String REALM = "test-realm";
  private static final long CATALOG_ID = 99L;
  private static final String OWNER = "test-principal";

  private JdbcTransactionPersistence persistence;
  private TransactionService service;

  @BeforeEach
  void setUp() throws Exception {
    String jdbcUrl =
        "jdbc:h2:mem:txnsvc_test_"
            + UUID.randomUUID()
            + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL;DATABASE_TO_UPPER=false";
    DataSource dataSource = JdbcConnectionPool.create(jdbcUrl, "sa", "");

    DatasourceOperations ops =
        new DatasourceOperations(
            dataSource,
            new RelationalJdbcConfiguration() {
              @Override
              public java.util.Optional<Integer> maxRetries() {
                return java.util.Optional.of(1);
              }

              @Override
              public java.util.Optional<Long> maxDurationInMs() {
                return java.util.Optional.of(5000L);
              }

              @Override
              public java.util.Optional<Long> initialDelayInMs() {
                return java.util.Optional.empty();
              }

              @Override
              public java.util.Optional<String> databaseType() {
                return java.util.Optional.of("h2");
              }
            });
    InputStream schema =
        DatasourceOperations.class.getClassLoader().getResourceAsStream("h2/schema.sql");
    ops.executeScript(schema);

    persistence = new JdbcTransactionPersistence(dataSource, DatabaseType.H2, REALM, CATALOG_ID);
    service = new TransactionService(persistence);
  }

  // ---------------------------------------------------------------------------
  // State machine: begin → commit
  // ---------------------------------------------------------------------------

  @Test
  void beginTransactionCreatesInProgressTransaction() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);

    assertThat(txn.txnId()).isGreaterThan(0);
    assertThat(txn.txnToken()).isNotBlank();
    assertThat(txn.status()).isEqualTo(JdbcTransactionPersistence.TXN_STATUS_IN_PROGRESS);
    assertThat(txn.ownerPrincipal()).isEqualTo(OWNER);
  }

  @Test
  void commitTransitionsToCommitted() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);

    commit(txn);

    assertThat(service.getTransaction(txn.txnId()).status())
        .isEqualTo(JdbcTransactionPersistence.TXN_STATUS_COMMITTED);
  }

  @Test
  void abortTransactionTransitionsToAborted() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);

    service.abortTransaction(txn.txnId(), txn.txnToken());

    assertThat(service.getTransaction(txn.txnId()).status())
        .isEqualTo(JdbcTransactionPersistence.TXN_STATUS_ABORTED);
  }

  @Test
  void doubleCommitIsRejected() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    commit(txn);

    assertThatThrownBy(() -> service.prepareBranchPublish(txn.txnId(), txn.txnToken()))
        .isInstanceOf(BadRequestException.class);
  }

  @Test
  void commitAfterAbortIsRejected() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    service.abortTransaction(txn.txnId(), txn.txnToken());

    assertThatThrownBy(() -> service.prepareBranchPublish(txn.txnId(), txn.txnToken()))
        .isInstanceOf(BadRequestException.class);
  }

  @Test
  void commitWithWrongTokenIsRejected() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);

    assertThatThrownBy(() -> service.prepareBranchPublish(txn.txnId(), "wrong-token"))
        .isInstanceOf(ForbiddenException.class);
  }

  @Test
  void abortAlreadyCommittedIsRejected() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    commit(txn);

    assertThatThrownBy(() -> service.abortTransaction(txn.txnId(), txn.txnToken()))
        .isInstanceOf(BadRequestException.class);
  }

  // ---------------------------------------------------------------------------
  // Linked TxnSnapshot (REPEATABLE_READ creates a real txn_snapshots row)
  // ---------------------------------------------------------------------------

  @Test
  void beginRepeatableReadCreatesLinkedTxnSnapshot() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);

    assertThat(txn.txnSnapshotId()).isNotNull();
    // The linked snapshot row must exist in txn_snapshots
    var snap = persistence.findTxnSnapshot(txn.txnSnapshotId());
    assertThat(snap).isPresent();
    assertThat(snap.get().txnSnapshotId()).isEqualTo(txn.txnSnapshotId());
    assertThat(snap.get().readPoint()).isGreaterThanOrEqualTo(0);
    assertThat(snap.get().releasedAt()).isNull();
  }

  @Test
  void beginReadCommittedHasNoLinkedTxnSnapshot() throws Exception {
    var txn = service.beginTransaction("READ_COMMITTED", 3600, OWNER);

    assertThat(txn.txnSnapshotId()).isNull();
  }

  @Test
  void commitReleasesLinkedTxnSnapshot() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    long snapId = txn.txnSnapshotId();

    commit(txn);

    var snap = persistence.findTxnSnapshot(snapId);
    assertThat(snap).isPresent();
    assertThat(snap.get().releasedAt()).isNotNull();
  }

  @Test
  void abortReleasesLinkedTxnSnapshot() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    long snapId = txn.txnSnapshotId();

    service.abortTransaction(txn.txnId(), txn.txnToken());

    var snap = persistence.findTxnSnapshot(snapId);
    assertThat(snap).isPresent();
    assertThat(snap.get().releasedAt()).isNotNull();
  }

  @Test
  void linkedSnapshotIdIsDistinctFromTxnId() throws Exception {
    // txn_id and txn_snapshot_id both come from the same sequence, so they must differ
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);

    assertThat(txn.txnSnapshotId()).isNotEqualTo(txn.txnId());
  }

  // ---------------------------------------------------------------------------
  // Subtransactions and attempts
  // ---------------------------------------------------------------------------

  @Test
  void eachAttemptGetsItsOwnBranch() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    var subtxn = createSubtxn(txn, "ns.orders");

    var first = startAttempt(txn, subtxn);
    var second = startAttempt(txn, subtxn);

    assertThat(second.attempt()).isGreaterThan(first.attempt());
    assertThat(second.branch()).isNotEqualTo(first.branch());
  }

  @Test
  void theFirstAttemptToCommitWins() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    var subtxn = createSubtxn(txn, "ns.orders");
    var first = startAttempt(txn, subtxn);
    var second = startAttempt(txn, subtxn);

    boolean secondWon = commitAttempt(txn, subtxn, second, 200L);
    boolean firstWon = commitAttempt(txn, subtxn, first, 100L);

    assertThat(secondWon).isTrue();
    assertThat(firstWon).isFalse();
    var winner = service.prepareBranchPublish(txn.txnId(), txn.txnToken()).winners();
    assertThat(winner).hasSize(1);
    assertThat(winner.get(0).branchName()).isEqualTo(second.branch());
    assertThat(winner.get(0).branchHeadSnapshotId()).isEqualTo(200L);
  }

  @Test
  void anAttemptCannotStartAfterTheSubtransactionCommitted() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    var subtxn = createSubtxn(txn, "ns.orders");
    commitAttempt(txn, subtxn, startAttempt(txn, subtxn), 1L);

    assertThatThrownBy(() -> startAttempt(txn, subtxn)).isInstanceOf(BadRequestException.class);
  }

  @Test
  void aTableCanBelongToOnlyOneSubtransaction() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    createSubtxn(txn, "ns.orders");

    assertThatThrownBy(() -> createSubtxn(txn, "ns.orders"))
        .isInstanceOf(TransactionService.TableAlreadyOwnedException.class);
  }

  @Test
  void anAbortedSubtransactionFreesItsTable() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    var subtxn = createSubtxn(txn, "ns.orders");
    service.rollbackSubtransaction(
        txn.txnId(), subtxn.subtxn().subtxnId(), subtxn.subtxn().subtxnToken(), null, false);

    var again = createSubtxn(txn, "ns.orders");

    assertThat(again.subtxn().subtxnId()).isNotEqualTo(subtxn.subtxn().subtxnId());
  }

  @Test
  void anOpenSubtransactionBlocksThePublish() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    var subtxn = createSubtxn(txn, "ns.orders");
    var attempt = startAttempt(txn, subtxn);

    assertThatThrownBy(() -> service.prepareBranchPublish(txn.txnId(), txn.txnToken()))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("IN_PROGRESS");

    commitAttempt(txn, subtxn, attempt, 1L);
    assertThat(service.prepareBranchPublish(txn.txnId(), txn.txnToken()).winners()).hasSize(1);
  }

  @Test
  void anAbortedSubtransactionIsSkippedAtPublish() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    var kept = createSubtxn(txn, "ns.orders");
    var aborted = createSubtxn(txn, "ns.customers");
    commitAttempt(txn, kept, startAttempt(txn, kept), 1L);
    service.rollbackSubtransaction(
        txn.txnId(), aborted.subtxn().subtxnId(), aborted.subtxn().subtxnToken(), null, false);

    var winners = service.prepareBranchPublish(txn.txnId(), txn.txnToken()).winners();

    assertThat(winners)
        .extracting(JdbcTransactionPersistence.BranchOp::tableUuid)
        .containsExactly("ns.orders");
  }

  @Test
  void rollbackKeepsTheSubtransactionOpenForAnotherAttempt() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    var subtxn = createSubtxn(txn, "ns.orders");
    startAttempt(txn, subtxn);

    service.rollbackSubtransaction(
        txn.txnId(), subtxn.subtxn().subtxnId(), subtxn.subtxn().subtxnToken(), null, true);

    var retry = startAttempt(txn, subtxn);
    assertThat(commitAttempt(txn, subtxn, retry, 7L)).isTrue();
  }

  @Test
  void aCommittedSubtransactionCannotBeRolledBack() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    var subtxn = createSubtxn(txn, "ns.orders");
    commitAttempt(txn, subtxn, startAttempt(txn, subtxn), 1L);

    assertThatThrownBy(() ->
            service.rollbackSubtransaction(
                txn.txnId(), subtxn.subtxn().subtxnId(), subtxn.subtxn().subtxnToken(), null, true))
        .isInstanceOf(BadRequestException.class);
    assertThat(service.prepareBranchPublish(txn.txnId(), txn.txnToken()).winners()).hasSize(1);
  }

  @Test
  void aWorkerCanResumeOnlyAnOpenSubtransaction() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    var subtxn = createSubtxn(txn, "ns.orders");
    long subtxnId = subtxn.subtxn().subtxnId();
    String token = subtxn.subtxn().subtxnToken();

    assertThat(service.getSubtransactionInfo(subtxnId, token).operations())
        .extracting(JdbcTransactionPersistence.OperationRow::tableUuid)
        .containsExactly("ns.orders");
    assertThatThrownBy(() -> service.getSubtransactionInfo(subtxnId, "wrong-token"))
        .isInstanceOf(ForbiddenException.class);
    assertThatThrownBy(() -> service.getSubtransactionInfo(99999L, token))
        .isInstanceOf(NotFoundException.class);

    commitAttempt(txn, subtxn, startAttempt(txn, subtxn), 1L);
    assertThatThrownBy(() -> service.getSubtransactionInfo(subtxnId, token))
        .isInstanceOf(BadRequestException.class);
  }

  @Test
  void onlyTheTokenHolderSeesASubtransactionsTables() throws Exception {
    var txn = service.beginTransaction("REPEATABLE_READ", 3600, OWNER);
    var subtxn = createSubtxn(txn, "ns.orders");
    long subtxnId = subtxn.subtxn().subtxnId();

    assertThat(
            service.branchOpsForSubtransaction(
                txn.txnId(), subtxnId, subtxn.subtxn().subtxnToken()))
        .extracting(JdbcTransactionPersistence.BranchOp::tableUuid)
        .containsExactly("ns.orders");
    assertThatThrownBy(
            () -> service.branchOpsForSubtransaction(txn.txnId(), subtxnId, "wrong-token"))
        .isInstanceOf(ForbiddenException.class);
  }

  // ---------------------------------------------------------------------------
  // Pinned reads fail closed
  // ---------------------------------------------------------------------------

  @Test
  void aPinnedReadResolvesTheVersionCurrentAtItsReadPoint() throws Exception {
    commitTable("t", "v1");
    String handle = service.createTransactionSnapshot(3600).handle();
    commitTable("t", "v2");

    assertThat(service.resolveTableMetadataLocation("t", handle)).hasValue("v1");
  }

  @Test
  void aTableCreatedAfterTheReadPointIsNotFoundAtIt() throws Exception {
    commitTable("old", "v1");
    String handle = service.createTransactionSnapshot(3600).handle();
    commitTable("new", "v1");

    assertThat(service.resolveTableMetadataLocation("new", handle)).isEmpty();
    assertThat(service.explainResolutionMiss("new", handle))
        .isEqualTo(TransactionService.ResolutionMiss.NOT_CREATED_YET);
  }

  @Test
  void aReadPointWhoseHistoryWasPurgedIsTooOld() throws Exception {
    commitTable("t", "v1");
    String handle = service.createTransactionSnapshot(3600).handle();
    commitTable("t", "v2");
    commitTable("t", "v3");
    long watermark = persistence.captureReadPoint();
    persistence.upsertWatermark(watermark);
    persistence.purgeCommittedSnapshotsBelowWatermark(watermark);

    assertThat(service.resolveTableMetadataLocation("t", handle)).isEmpty();
    assertThat(service.explainResolutionMiss("t", handle))
        .isEqualTo(TransactionService.ResolutionMiss.TOO_OLD);
  }

  @Test
  void aTableWithNoRecordedCommitsHasNoHistory() throws Exception {
    String handle = service.createTransactionSnapshot(3600).handle();

    assertThat(service.explainResolutionMiss("never-recorded", handle))
        .isEqualTo(TransactionService.ResolutionMiss.NO_HISTORY);
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  /** Records one committed version of {@code table}, advancing the commit clock. */
  private void commitTable(String table, String metadataLocation) throws Exception {
    persistence.insertCommittedTableSnapshotRow(
        new JdbcTransactionPersistence.CommittedTableSnapshotRow(
            table, JdbcTransactionPersistence.UNASSIGNED_SCN, null, metadataLocation));
  }

  private void commit(JdbcTransactionPersistence.TransactionRow txn) throws Exception {
    service.prepareBranchPublish(txn.txnId(), txn.txnToken());
    service.finalizeCommit(txn.txnId());
  }

  private TransactionService.SubtxnInfo createSubtxn(
      JdbcTransactionPersistence.TransactionRow txn, String table) throws Exception {
    return service.createSubtransaction(
        txn.txnId(),
        txn.txnToken(),
        null,
        3600,
        List.of(new TransactionService.SubtxnTableSpec(table, 1L, null)));
  }

  private TransactionService.AttemptInfo startAttempt(
      JdbcTransactionPersistence.TransactionRow txn, TransactionService.SubtxnInfo subtxn)
      throws Exception {
    return service.startSubtransactionAttempt(
        txn.txnId(), subtxn.subtxn().subtxnId(), subtxn.subtxn().subtxnToken());
  }

  /** Commits {@code attempt} with every table's branch head at {@code head}; true if it won. */
  private boolean commitAttempt(
      JdbcTransactionPersistence.TransactionRow txn,
      TransactionService.SubtxnInfo subtxn,
      TransactionService.AttemptInfo attempt,
      long head)
      throws Exception {
    List<JdbcTransactionPersistence.BranchHead> heads =
        subtxn.operations().stream()
            .map(op -> new JdbcTransactionPersistence.BranchHead(op.opId(), attempt.branch(), head))
            .toList();
    return service.commitSubtransactionAttempt(
        txn.txnId(),
        subtxn.subtxn().subtxnId(),
        subtxn.subtxn().subtxnToken(),
        attempt.attempt(),
        heads);
  }
}
