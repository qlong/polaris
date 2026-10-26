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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.polaris.spark.rest.GetSubtransactionRESTResponse;
import org.apache.polaris.spark.rest.SubtransactionAttemptRESTResponse;
import org.apache.polaris.spark.rest.SubtransactionOperationRESTResponse;
import org.apache.polaris.spark.rest.TransactionRESTResponse;
import org.apache.spark.sql.RuntimeConfig;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import scala.Option;

public class TransactionManagerTest {

  private PolarisRESTCatalog mockRestCatalog;
  private org.apache.iceberg.catalog.Catalog mockIcebergCatalog;
  private SparkSession mockSpark;
  private RuntimeConfig mockConf;
  private TransactionManager txnManager;

  /** Simple in-memory conf store backed by a Map. */
  private final Map<String, String> confStore = new HashMap<>();

  private static final String CATALOG = "polaris";

  @BeforeEach
  public void setup() {
    mockRestCatalog = mock(PolarisRESTCatalog.class);
    mockSpark = mock(SparkSession.class);
    mockConf = mock(RuntimeConfig.class);
    when(mockSpark.conf()).thenReturn(mockConf);

    // Wire conf mock to use confStore
    when(mockConf.getOption(anyString()))
        .thenAnswer(inv -> {
          String key = inv.getArgument(0);
          String val = confStore.get(key);
          return val != null ? Option.apply(val) : Option.empty();
        });
    org.mockito.Mockito.doAnswer(
            inv -> {
              confStore.put(inv.getArgument(0), inv.getArgument(1));
              return null;
            })
        .when(mockConf)
        .set(anyString(), anyString());
    org.mockito.Mockito.doAnswer(
            inv -> {
              confStore.remove(inv.getArgument(0));
              return null;
            })
        .when(mockConf)
        .unset(anyString());

    txnManager = new TransactionManager(mockRestCatalog, CATALOG);
    confStore.clear();

    mockIcebergCatalog = mock(org.apache.iceberg.catalog.Catalog.class);
    txnManager.setIcebergCatalog(mockIcebergCatalog);
  }

  // -------------------------------------------------------------------------
  // begin()
  // -------------------------------------------------------------------------

  @Test
  public void testBeginSetsPendingIsolation() {
    txnManager.begin(mockSpark, "REPEATABLE_READ", false);

    String key = String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG);
    assertThat(confStore.get(key)).isEqualTo("REPEATABLE_READ");
  }

  @Test
  public void testBeginThrowsIfAlreadyInProgress() {
    txnManager.begin(mockSpark, "REPEATABLE_READ", false);

    assertThatThrownBy(() -> txnManager.begin(mockSpark, "READ_COMMITTED", false))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Transaction already in progress");
  }

  @Test
  public void testBeginDoesNotCallRestYet() {
    txnManager.begin(mockSpark, "REPEATABLE_READ", false);

    verify(mockRestCatalog, never()).beginTransaction(anyString(), anyInt());
  }

  // -------------------------------------------------------------------------
  // setIsolationLevel()
  // -------------------------------------------------------------------------

  @Test
  public void testSetIsolationLevelUpdatesConf() {
    txnManager.begin(mockSpark, "REPEATABLE_READ", false);
    txnManager.setIsolationLevel(mockSpark, "READ_COMMITTED");

    String key = String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG);
    assertThat(confStore.get(key)).isEqualTo("READ_COMMITTED");
  }

  @Test
  public void testSetIsolationLevelThrowsIfNoTransaction() {
    assertThatThrownBy(() -> txnManager.setIsolationLevel(mockSpark, "REPEATABLE_READ"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("No transaction in progress");
  }

  @Test
  public void testSetIsolationLevelThrowsIfActive() {
    // Simulate ACTIVE state: both pending and txn_id are set
    confStore.put(
        String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG), "REPEATABLE_READ");
    confStore.put(String.format(TransactionManager.CONF_TXN_ID, CATALOG), "42");

    assertThatThrownBy(() -> txnManager.setIsolationLevel(mockSpark, "READ_COMMITTED"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("already ACTIVE");
  }

  // -------------------------------------------------------------------------
  // resolveMetadataLocation() — the transaction's read point
  // -------------------------------------------------------------------------

  @Test
  public void testResolveReturnsEmptyWhenNoTransaction() {
    TableIdentifier ident = TableIdentifier.of(Namespace.of("ns"), "orders");
    Optional<String> result = txnManager.resolveMetadataLocation(mockSpark, ident);

    assertThat(result).isEmpty();
    verify(mockRestCatalog, never()).beginTransaction(anyString(), anyInt());
  }

  @Test
  public void testResolveReturnsEmptyForReadCommitted() {
    txnManager.begin(mockSpark, "READ_COMMITTED", false);
    TableIdentifier ident = TableIdentifier.of(Namespace.of("ns"), "orders");
    Optional<String> result = txnManager.resolveMetadataLocation(mockSpark, ident);

    assertThat(result).isEmpty();
    verify(mockRestCatalog, never()).resolveTableMetadataLocation(any(), anyString());
    verify(mockRestCatalog, never()).beginTransaction(anyString(), anyInt());
  }

  @Test
  public void testResolveRepeatableReadPinsAStatelessHandleWithoutAServerTransaction() {
    when(mockRestCatalog.createTransactionSnapshot(anyInt())).thenReturn("handle-abc");
    when(mockRestCatalog.resolveTableMetadataLocation(any(), eq("handle-abc")))
        .thenReturn("file:///tmp/v5.metadata.json");

    txnManager.begin(mockSpark, "REPEATABLE_READ", false);
    TableIdentifier ident = TableIdentifier.of(Namespace.of("ns"), "orders");
    Optional<String> first = txnManager.resolveMetadataLocation(mockSpark, ident);
    Optional<String> second = txnManager.resolveMetadataLocation(mockSpark, ident);

    assertThat(first).hasValue("file:///tmp/v5.metadata.json");
    assertThat(second).hasValue("file:///tmp/v5.metadata.json");
    // One read point for the whole transaction, and no server-side write transaction.
    verify(mockRestCatalog, org.mockito.Mockito.times(1)).createTransactionSnapshot(anyInt());
    verify(mockRestCatalog, never()).beginTransaction(anyString(), anyInt());
  }

  // -------------------------------------------------------------------------
  // attachSnapshot() / detachSnapshot() — Pillar 2, consuming an external snapshot
  // -------------------------------------------------------------------------

  @Test
  public void testAttachSnapshotResolvesWithoutLocalBegin() {
    when(mockRestCatalog.resolveTableMetadataLocation(any(), eq("handle-555")))
        .thenReturn("file:///tmp/pinned/v9.metadata.json");

    // No begin() — the session merely attaches to a coordinator's exported snapshot.
    txnManager.attachSnapshot(mockSpark, "handle-555");
    TableIdentifier ident = TableIdentifier.of(Namespace.of("ns"), "orders");
    Optional<String> result = txnManager.resolveMetadataLocation(mockSpark, ident);

    assertThat(result).hasValue("file:///tmp/pinned/v9.metadata.json");
    // Never starts a local transaction to consume an external snapshot.
    verify(mockRestCatalog, never()).beginTransaction(anyString(), anyInt());
    verify(mockRestCatalog).resolveTableMetadataLocation(any(), eq("handle-555"));
    assertThat(confStore.get(String.format(TransactionManager.CONF_ATTACHED_SNAPSHOT_ID, CATALOG)))
        .isEqualTo("handle-555");
  }

  @Test
  public void testDetachSnapshotReturnsToLatest() {
    when(mockRestCatalog.resolveTableMetadataLocation(any(), anyString()))
        .thenReturn("file:///tmp/pinned/v9.metadata.json");
    txnManager.attachSnapshot(mockSpark, "handle-555");
    txnManager.detachSnapshot(mockSpark);

    TableIdentifier ident = TableIdentifier.of(Namespace.of("ns"), "orders");
    Optional<String> result = txnManager.resolveMetadataLocation(mockSpark, ident);

    assertThat(result).isEmpty();
    assertThat(confStore.get(String.format(TransactionManager.CONF_ATTACHED_SNAPSHOT_ID, CATALOG)))
        .isNull();
  }

  @Test
  public void testIsAttachedSnapshotMode() {
    assertThat(txnManager.isAttachedSnapshotMode(mockSpark)).isFalse();
    txnManager.attachSnapshot(mockSpark, "handle-555");
    assertThat(txnManager.isAttachedSnapshotMode(mockSpark)).isTrue();
    txnManager.detachSnapshot(mockSpark);
    assertThat(txnManager.isAttachedSnapshotMode(mockSpark)).isFalse();
  }

  @Test
  public void testAttachSnapshotThrowsIfTransactionInProgress() {
    txnManager.begin(mockSpark, "REPEATABLE_READ", false);

    assertThatThrownBy(() -> txnManager.attachSnapshot(mockSpark, "handle-555"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("transaction is in progress");
  }

  // -------------------------------------------------------------------------
  // commit()
  // -------------------------------------------------------------------------

  @Test
  public void testCommitCallsRestWhenActive() {
    confStore.put(
        String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG), "REPEATABLE_READ");
    confStore.put(String.format(TransactionManager.CONF_TXN_ID, CATALOG), "42");
    confStore.put(String.format(TransactionManager.CONF_TXN_TOKEN, CATALOG), "secret");
    confStore.put(String.format(TransactionManager.CONF_TXN_SNAPSHOT_ID, CATALOG), "7");

    txnManager.commit(mockSpark);

    verify(mockRestCatalog).commitTransaction(eq(42L), eq("secret"));
    // conf should be cleared
    assertThat(confStore.get(String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG)))
        .isNull();
    assertThat(confStore.get(String.format(TransactionManager.CONF_TXN_ID, CATALOG))).isNull();
  }

  @Test
  public void testCommitNoOpWhenPending() {
    txnManager.begin(mockSpark, "REPEATABLE_READ", false); // PENDING state

    txnManager.commit(mockSpark);

    verify(mockRestCatalog, never()).commitTransaction(anyLong(), anyString());
    assertThat(confStore.get(String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG)))
        .isNull();
  }

  @Test
  public void testCommitNoOpWhenNoTransaction() {
    txnManager.commit(mockSpark); // nothing to commit

    verify(mockRestCatalog, never()).commitTransaction(anyLong(), anyString());
  }

  // -------------------------------------------------------------------------
  // rollback()
  // -------------------------------------------------------------------------

  @Test
  public void testRollbackCallsAbortWhenActive() {
    confStore.put(
        String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG), "REPEATABLE_READ");
    confStore.put(String.format(TransactionManager.CONF_TXN_ID, CATALOG), "55");
    confStore.put(String.format(TransactionManager.CONF_TXN_TOKEN, CATALOG), "tok55");

    txnManager.rollback(mockSpark);

    verify(mockRestCatalog).abortTransaction(55L, "tok55");
    assertThat(confStore.get(String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG)))
        .isNull();
  }

  // -------------------------------------------------------------------------
  // Fan-out: coordinator (CREATE SUBTRANSACTION) and workers (one attempt each)
  // -------------------------------------------------------------------------

  @Test
  public void testCreateSubtransactionStartsTheServerTransactionWhenPending() {
    TransactionRESTResponse txnResp = mock(TransactionRESTResponse.class);
    when(txnResp.txnId()).thenReturn(10L);
    when(txnResp.txnToken()).thenReturn("tok10");
    when(txnResp.txnSnapshot()).thenReturn("handle-50");
    when(mockRestCatalog.beginTransaction(anyString(), anyInt())).thenReturn(txnResp);

    txnManager.begin(mockSpark, "REPEATABLE_READ", false);
    txnManager.createSubtransactionForOrchestrator(
        mockSpark, TableIdentifier.of(Namespace.of("demo_ns"), "orders"));

    verify(mockRestCatalog)
        .beginTransaction("REPEATABLE_READ", TransactionManager.DEFAULT_LEASE_SECONDS);
    verify(mockRestCatalog)
        .createSubtransaction(
            10L,
            "tok10",
            java.util.List.of("demo_ns.orders"),
            TransactionManager.DEFAULT_LEASE_SECONDS);
    assertThat(txnManager.isBranchFanOut(mockSpark)).isTrue();
  }

  @Test
  public void testCreateSubtransactionSendsEveryTableOfTheUnit() {
    activeServerTransaction(77L, "tok77");

    txnManager.createSubtransactionForOrchestrator(
        mockSpark,
        java.util.List.of(
            TableIdentifier.of(Namespace.of("demo_ns"), "orders"),
            TableIdentifier.of(Namespace.of("demo_ns"), "customers")));

    verify(mockRestCatalog, never()).beginTransaction(anyString(), anyInt());
    verify(mockRestCatalog)
        .createSubtransaction(
            77L,
            "tok77",
            java.util.List.of("demo_ns.orders", "demo_ns.customers"),
            TransactionManager.DEFAULT_LEASE_SECONDS);
  }

  @Test
  public void testCreateSubtransactionThrowsWhenNoTransaction() {
    assertThatThrownBy(() ->
            txnManager.createSubtransactionForOrchestrator(
                mockSpark, TableIdentifier.of(Namespace.of("demo_ns"), "orders")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("No active transaction");
  }

  @Test
  public void testBeginWorkerStartsAnAttemptAndCreatesItsBranchOnEveryTable() {
    org.apache.iceberg.Table orders = mockTableWithManageSnapshots();
    org.apache.iceberg.Table customers = mockTableWithManageSnapshots();
    when(mockIcebergCatalog.loadTable(TableIdentifier.parse("demo_ns.orders"))).thenReturn(orders);
    when(mockIcebergCatalog.loadTable(TableIdentifier.parse("demo_ns.customers")))
        .thenReturn(customers);
    workerSubtransaction(7L, operation("demo_ns.orders", 5L), operation("demo_ns.customers", 6L));

    txnManager.beginWorkerSubtransaction(mockSpark, 42L, "subtok");

    verify(mockRestCatalog).startSubtransactionAttempt(7L, 42L, "subtok");
    verify(orders.manageSnapshots()).createBranch("txn_attempt2", 5L);
    verify(customers.manageSnapshots()).createBranch("txn_attempt2", 6L);
    assertThat(txnManager.isWorkerMode(mockSpark)).isTrue();
    assertThat(txnManager.workerBranch(mockSpark)).hasValue("txn_attempt2");
    assertThat(txnManager.getWorkerTables(mockSpark))
        .containsExactly("demo_ns.orders", "demo_ns.customers");
    assertThat(confStore.get(String.format(TransactionManager.CONF_TXN_SNAPSHOT_ID, CATALOG)))
        .isEqualTo("handle-99");
  }

  @Test
  public void testBeginWorkerThrowsIfTransactionAlreadyActive() {
    txnManager.begin(mockSpark, "REPEATABLE_READ", false);

    assertThatThrownBy(() -> txnManager.beginWorkerSubtransaction(mockSpark, 42L, "subtok"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Transaction already in progress");
    verify(mockRestCatalog, never()).startSubtransactionAttempt(anyLong(), anyLong(), anyString());
  }

  @Test
  public void testCommitWorkerCommitsItsAttemptAndClearsConf() {
    beginWorkerOnOrders();

    txnManager.commitWorkerSubtransaction(mockSpark);

    verify(mockRestCatalog).commitSubtransaction(7L, 42L, "subtok", 2);
    assertThat(txnManager.isWorkerMode(mockSpark)).isFalse();
    assertThat(confStore.get(String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG)))
        .isNull();
  }

  @Test
  public void testRollbackWorkerDropsItsAttemptAndKeepsTheSubtransactionOpen() {
    beginWorkerOnOrders();

    txnManager.rollbackWorkerSubtransaction(mockSpark);

    verify(mockRestCatalog).rollbackSubtransaction(7L, 42L, "subtok", null, true, 2);
    verify(mockRestCatalog, never()).commitSubtransaction(anyLong(), anyLong(), anyString(), any());
    assertThat(txnManager.isWorkerMode(mockSpark)).isFalse();
  }

  @Test
  public void testAbortWorkerAbandonsTheSubtransactionAndClearsConf() {
    beginWorkerOnOrders();

    txnManager.abortWorkerSubtransaction(mockSpark);

    verify(mockRestCatalog).abortSubtransaction(7L, 42L, "subtok");
    verify(mockRestCatalog, never())
        .rollbackSubtransaction(anyLong(), anyLong(), anyString(), any(), anyBoolean(), any());
    assertThat(txnManager.isWorkerMode(mockSpark)).isFalse();
  }

  @Test
  public void testCommitWorkerThrowsIfNotInWorkerMode() {
    assertThatThrownBy(() -> txnManager.commitWorkerSubtransaction(mockSpark))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Not in worker mode");
  }

  @Test
  public void testCoordinatorCommitThrowsInWorkerMode() {
    beginWorkerOnOrders();

    assertThatThrownBy(() -> txnManager.commit(mockSpark))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("use COMMIT SUBTRANSACTION");
  }

  // -------------------------------------------------------------------------
  // READ ONLY transactions
  // -------------------------------------------------------------------------

  @Test
  public void testBeginReadOnlySetsFlag() {
    txnManager.begin(mockSpark, "REPEATABLE_READ", true);

    assertThat(confStore.get(String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG)))
        .isEqualTo("REPEATABLE_READ");
    assertThat(confStore.get(String.format(TransactionManager.CONF_READ_ONLY, CATALOG)))
        .isEqualTo("true");
  }

  @Test
  public void testBeginReadWriteDoesNotSetFlag() {
    txnManager.begin(mockSpark, "REPEATABLE_READ", false);

    assertThat(confStore.get(String.format(TransactionManager.CONF_READ_ONLY, CATALOG))).isNull();
  }

  @Test
  public void testCommitReadOnlyIsClientSideNoOp() {
    txnManager.begin(mockSpark, "REPEATABLE_READ", true);
    // Simulate some table reads (snapshot handle pinned lazily — stored without a write txn)
    confStore.put(
        String.format(TransactionManager.CONF_TXN_SNAPSHOT_ID, CATALOG), "read-only-handle");

    txnManager.commit(mockSpark);

    // No REST call to commit
    verify(mockRestCatalog, never()).commitTransaction(anyLong(), anyString());
    verify(mockRestCatalog, never()).abortTransaction(anyLong(), anyString());
    // Conf fully cleared
    assertThat(confStore.get(String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG)))
        .isNull();
    assertThat(confStore.get(String.format(TransactionManager.CONF_READ_ONLY, CATALOG))).isNull();
    assertThat(confStore.get(String.format(TransactionManager.CONF_TXN_SNAPSHOT_ID, CATALOG)))
        .isNull();
  }

  @Test
  public void testRollbackReadOnlyIsClientSideNoOp() {
    txnManager.begin(mockSpark, "READ_COMMITTED", true);

    txnManager.rollback(mockSpark);

    verify(mockRestCatalog, never()).abortTransaction(anyLong(), anyString());
    assertThat(confStore.get(String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG)))
        .isNull();
    assertThat(confStore.get(String.format(TransactionManager.CONF_READ_ONLY, CATALOG))).isNull();
  }

  @Test
  public void testResolveReadOnlyRepeatableReadMintsHandleLazily() {
    when(mockRestCatalog.createTransactionSnapshot(anyInt())).thenReturn("ro-handle-xyz");
    when(mockRestCatalog.resolveTableMetadataLocation(any(), eq("ro-handle-xyz")))
        .thenReturn("file:///tmp/pinned/v3.metadata.json");

    txnManager.begin(mockSpark, "REPEATABLE_READ", true);
    TableIdentifier ident = TableIdentifier.of(Namespace.of("ns"), "orders");
    Optional<String> result = txnManager.resolveMetadataLocation(mockSpark, ident);

    assertThat(result).hasValue("file:///tmp/pinned/v3.metadata.json");
    // A stateless snapshot was minted — no write transaction ever started
    verify(mockRestCatalog).createTransactionSnapshot(TransactionManager.DEFAULT_LEASE_SECONDS);
    verify(mockRestCatalog, never()).beginTransaction(anyString(), anyInt());
    // Handle stored for subsequent reads in the same transaction
    assertThat(confStore.get(String.format(TransactionManager.CONF_TXN_SNAPSHOT_ID, CATALOG)))
        .isEqualTo("ro-handle-xyz");
  }

  @Test
  public void testResolveReadOnlyRepeatableReadReusesHandleOnSecondRead() {
    when(mockRestCatalog.createTransactionSnapshot(anyInt())).thenReturn("ro-handle-xyz");
    when(mockRestCatalog.resolveTableMetadataLocation(any(), anyString()))
        .thenReturn("file:///tmp/pinned/v3.metadata.json");

    txnManager.begin(mockSpark, "REPEATABLE_READ", true);
    TableIdentifier ident = TableIdentifier.of(Namespace.of("ns"), "orders");
    txnManager.resolveMetadataLocation(mockSpark, ident); // first read — mints handle
    txnManager.resolveMetadataLocation(mockSpark, ident); // second read — reuses handle

    // createTransactionSnapshot called only once
    verify(mockRestCatalog, org.mockito.Mockito.times(1)).createTransactionSnapshot(anyInt());
  }

  @Test
  public void testResolveReadOnlyReadCommittedReturnsEmpty() {
    txnManager.begin(mockSpark, "READ_COMMITTED", true);
    TableIdentifier ident = TableIdentifier.of(Namespace.of("ns"), "orders");
    Optional<String> result = txnManager.resolveMetadataLocation(mockSpark, ident);

    assertThat(result).isEmpty();
    // No server call at all for READ COMMITTED READ ONLY
    verify(mockRestCatalog, never()).createTransactionSnapshot(anyInt());
    verify(mockRestCatalog, never()).beginTransaction(anyString(), anyInt());
    verify(mockRestCatalog, never()).resolveTableMetadataLocation(any(), anyString());
  }

  // -------------------------------------------------------------------------
  // Helper
  // -------------------------------------------------------------------------

  private void activeServerTransaction(long txnId, String token) {
    confStore.put(
        String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG), "REPEATABLE_READ");
    confStore.put(String.format(TransactionManager.CONF_TXN_ID, CATALOG), String.valueOf(txnId));
    confStore.put(String.format(TransactionManager.CONF_TXN_TOKEN, CATALOG), token);
  }

  private static SubtransactionOperationRESTResponse operation(String table, Long baseSnapshot) {
    SubtransactionOperationRESTResponse op = mock(SubtransactionOperationRESTResponse.class);
    when(op.tableUuid()).thenReturn(table);
    when(op.baseSnapshotId()).thenReturn(baseSnapshot);
    return op;
  }

  /** The worker's GET returns these operations; its attempt is #2 on branch txn_attempt2. */
  private void workerSubtransaction(long txnId, SubtransactionOperationRESTResponse... ops) {
    GetSubtransactionRESTResponse info = mock(GetSubtransactionRESTResponse.class);
    when(info.txnId()).thenReturn(txnId);
    when(info.txnSnapshot()).thenReturn("handle-99");
    when(info.operations()).thenReturn(java.util.List.of(ops));
    when(mockRestCatalog.getSubtransaction(anyLong(), anyString())).thenReturn(info);
    SubtransactionAttemptRESTResponse attempt = mock(SubtransactionAttemptRESTResponse.class);
    when(attempt.attempt()).thenReturn(2);
    when(attempt.branch()).thenReturn("txn_attempt2");
    when(mockRestCatalog.startSubtransactionAttempt(anyLong(), anyLong(), anyString()))
        .thenReturn(attempt);
  }

  private void beginWorkerOnOrders() {
    when(mockIcebergCatalog.loadTable(any())).thenReturn(mockTableWithManageSnapshots());
    workerSubtransaction(7L, operation("demo_ns.orders", 5L));
    txnManager.beginWorkerSubtransaction(mockSpark, 42L, "subtok");
  }

  private static org.apache.iceberg.Table mockTableWithManageSnapshots() {
    return mock(org.apache.iceberg.Table.class, org.mockito.Mockito.RETURNS_DEEP_STUBS);
  }

  private static <T> T any() {
    return org.mockito.ArgumentMatchers.any();
  }
}
