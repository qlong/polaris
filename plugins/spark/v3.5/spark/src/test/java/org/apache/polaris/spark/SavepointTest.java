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
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableCommit;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.apache.polaris.spark.rest.GetSubtransactionRESTResponse;
import org.apache.polaris.spark.rest.SubtransactionAttemptRESTResponse;
import org.apache.polaris.spark.rest.SubtransactionOperationRESTResponse;
import org.apache.spark.sql.RuntimeConfig;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import scala.Option;

/**
 * SAVEPOINT / ROLLBACK TO SAVEPOINT / RELEASE SAVEPOINT, through {@link TransactionManager}'s API,
 * against an in-memory Iceberg catalog behind a mocked REST catalog that applies each multi-table
 * commit the way a catalog does. Each test checks which data files the tables end up with.
 */
class SavepointTest {
  private static final String CATALOG = "polaris";
  private static final TableIdentifier ORDERS = TableIdentifier.of("ns", "orders");
  private static final TableIdentifier CUSTOMERS = TableIdentifier.of("ns", "customers");

  private final Map<String, String> confStore = new HashMap<>();
  private SparkSession spark;
  private PolarisRESTCatalog polaris;
  private InMemoryCatalog store;
  private TransactionManager txn;
  private int attempts;

  @BeforeEach
  void setUp() {
    spark = mock(SparkSession.class);
    RuntimeConfig conf = mock(RuntimeConfig.class);
    when(spark.conf()).thenReturn(conf);
    when(conf.getOption(anyString()))
        .thenAnswer(inv -> Option.apply(confStore.get(inv.<String>getArgument(0))));
    doAnswer(inv -> confStore.put(inv.getArgument(0), inv.getArgument(1)))
        .when(conf)
        .set(anyString(), anyString());
    doAnswer(inv -> confStore.remove(inv.<String>getArgument(0))).when(conf).unset(anyString());

    store = new InMemoryCatalog();
    store.initialize("test", Map.of());
    store.createNamespace(Namespace.of("ns"));
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    store.createTable(ORDERS, schema, PartitionSpec.unpartitioned());
    store.createTable(CUSTOMERS, schema, PartitionSpec.unpartitioned());
    appendToMain(ORDERS, "o-seed");
    appendToMain(CUSTOMERS, "c-seed");

    RESTCatalog rest = mock(RESTCatalog.class);
    when(rest.loadTable(org.mockito.ArgumentMatchers.any(TableIdentifier.class)))
        .thenAnswer(inv -> store.loadTable(inv.getArgument(0)));
    doAnswer(
            inv -> {
              List<TableCommit> commits = inv.getArgument(0);
              commits.forEach(this::apply);
              return null;
            })
        .when(rest)
        .commitTransaction(anyList());

    polaris = mock(PolarisRESTCatalog.class);
    txn = new TransactionManager(polaris, CATALOG);
    txn.setIcebergCatalog(rest);
  }

  // -------------------------------------------------------------------------
  // Single-session transaction
  // -------------------------------------------------------------------------

  @Test
  void rollbackToSavepointUndoesLaterWritesAndKeepsEarlierOnes() {
    txn.begin(spark, "REPEATABLE_READ", false);
    write(ORDERS, "o-1");
    write(CUSTOMERS, "c-1");
    txn.savepoint(spark, "S1");
    write(ORDERS, "o-2");
    write(CUSTOMERS, "c-2");

    txn.rollbackToSavepoint(spark, "S1");
    txn.commit(spark);

    assertThat(mainFiles(ORDERS)).containsExactlyInAnyOrder("o-seed", "o-1");
    assertThat(mainFiles(CUSTOMERS)).containsExactlyInAnyOrder("c-seed", "c-1");
  }

  @Test
  void aTableFirstWrittenAfterTheSavepointIsLeftOutOfTheCommit() {
    txn.begin(spark, "REPEATABLE_READ", false);
    write(ORDERS, "o-1");
    txn.savepoint(spark, "S1");
    write(CUSTOMERS, "c-1");

    txn.rollbackToSavepoint(spark, "S1");

    assertThat(txn.isBranchTable(spark, CUSTOMERS)).isFalse();
    assertThat(store.loadTable(CUSTOMERS).refs()).doesNotContainKey(txn.txnBranch(spark));
    txn.commit(spark);
    assertThat(mainFiles(ORDERS)).containsExactlyInAnyOrder("o-seed", "o-1");
    assertThat(mainFiles(CUSTOMERS)).containsExactlyInAnyOrder("c-seed");
  }

  @Test
  void writesAfterARollbackToSavepointAreCommitted() {
    txn.begin(spark, "READ_COMMITTED", false);
    write(ORDERS, "o-1");
    txn.savepoint(spark, "S1");
    write(ORDERS, "o-2");
    txn.rollbackToSavepoint(spark, "S1");
    write(ORDERS, "o-3");
    write(CUSTOMERS, "c-1");

    txn.commit(spark);

    assertThat(mainFiles(ORDERS)).containsExactlyInAnyOrder("o-seed", "o-1", "o-3");
    assertThat(mainFiles(CUSTOMERS)).containsExactlyInAnyOrder("c-seed", "c-1");
  }

  @Test
  void rollbackToAnEarlierSavepointDiscardsTheLaterOnes() {
    txn.begin(spark, "REPEATABLE_READ", false);
    write(ORDERS, "o-1");
    txn.savepoint(spark, "S1");
    write(ORDERS, "o-2");
    txn.savepoint(spark, "S2");
    write(ORDERS, "o-3");

    txn.rollbackToSavepoint(spark, "S1");

    assertThatThrownBy(() -> txn.rollbackToSavepoint(spark, "S2"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Savepoint not found");
    txn.rollbackToSavepoint(spark, "S1"); // S1 itself is kept, and can be rolled back to again
    txn.commit(spark);
    assertThat(mainFiles(ORDERS)).containsExactlyInAnyOrder("o-seed", "o-1");
  }

  @Test
  void reusingANameReplacesTheSavepoint() {
    txn.begin(spark, "REPEATABLE_READ", false);
    txn.savepoint(spark, "S1");
    write(ORDERS, "o-1");
    txn.savepoint(spark, "S1");
    write(ORDERS, "o-2");

    txn.rollbackToSavepoint(spark, "S1");
    txn.commit(spark);

    assertThat(mainFiles(ORDERS)).containsExactlyInAnyOrder("o-seed", "o-1");
  }

  @Test
  void releaseForgetsTheSavepointAndLaterOnesButKeepsTheData() {
    txn.begin(spark, "REPEATABLE_READ", false);
    write(ORDERS, "o-1");
    txn.savepoint(spark, "S1");
    write(ORDERS, "o-2");
    txn.savepoint(spark, "S2");

    txn.releaseSavepoint(spark, "S1");

    assertThatThrownBy(() -> txn.rollbackToSavepoint(spark, "S1"))
        .hasMessageContaining("Savepoint not found");
    assertThatThrownBy(() -> txn.rollbackToSavepoint(spark, "S2"))
        .hasMessageContaining("Savepoint not found");
    txn.commit(spark);
    assertThat(mainFiles(ORDERS)).containsExactlyInAnyOrder("o-seed", "o-1", "o-2");
  }

  @Test
  void aSavepointDoesNotOutliveItsTransaction() {
    txn.begin(spark, "REPEATABLE_READ", false);
    write(ORDERS, "o-1");
    txn.savepoint(spark, "S1");
    txn.commit(spark);

    txn.begin(spark, "REPEATABLE_READ", false);
    assertThatThrownBy(() -> txn.rollbackToSavepoint(spark, "S1"))
        .hasMessageContaining("Savepoint not found");
    txn.rollback(spark);
    assertThat(savepointKeys()).isEmpty();
  }

  // -------------------------------------------------------------------------
  // Errors
  // -------------------------------------------------------------------------

  @Test
  void aSavepointNeedsATransactionThatWrites() {
    assertThatThrownBy(() -> txn.savepoint(spark, "S1"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("read-write transaction");
    txn.begin(spark, "REPEATABLE_READ", true);
    assertThatThrownBy(() -> txn.savepoint(spark, "S1"))
        .hasMessageContaining("read-write transaction");
  }

  @Test
  void theCoordinatorOfAFanOutTransactionCannotTakeSavepoints() {
    confStore.put(
        String.format(TransactionManager.CONF_PENDING_ISOLATION, CATALOG), "REPEATABLE_READ");
    confStore.put(String.format(TransactionManager.CONF_TXN_ID, CATALOG), "7");

    assertThatThrownBy(() -> txn.savepoint(spark, "S1"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("worker session");
  }

  // -------------------------------------------------------------------------
  // Fan-out worker
  // -------------------------------------------------------------------------

  @Test
  void aWorkerRollsBackItsAttemptBranchesAndCommitsWhatItKept() {
    beginWorker(ORDERS, CUSTOMERS);
    String branch = txn.workerBranch(spark).orElseThrow();
    appendToBranch(ORDERS, branch, "o-1");
    txn.savepoint(spark, "S1");
    appendToBranch(ORDERS, branch, "o-2");
    appendToBranch(CUSTOMERS, branch, "c-1");

    txn.rollbackToSavepoint(spark, "S1");

    // Both tables keep their attempt branch (the server needs it at COMMIT SUBTRANSACTION).
    assertThat(branchFiles(ORDERS, branch)).containsExactlyInAnyOrder("o-seed", "o-1");
    assertThat(branchFiles(CUSTOMERS, branch)).containsExactlyInAnyOrder("c-seed");
    txn.commitWorkerSubtransaction(spark);
    assertThat(savepointKeys()).isEmpty(); // the attempt's savepoints end with it
  }

  @Test
  void aRetriedAttemptStartsWithoutThePreviousAttemptsSavepoints() {
    beginWorker(ORDERS);
    txn.savepoint(spark, "S1");
    txn.rollbackWorkerSubtransaction(spark);

    beginWorker(ORDERS);
    assertThatThrownBy(() -> txn.rollbackToSavepoint(spark, "S1"))
        .hasMessageContaining("Savepoint not found");
  }

  // -------------------------------------------------------------------------
  // Helpers
  // -------------------------------------------------------------------------

  /** A statement's write in the single-session transaction: creates the branch on first write. */
  private void write(TableIdentifier table, String file) {
    String branch = txn.txnBranch(spark);
    if (!txn.isBranchTable(spark, table)) {
      Snapshot base = store.loadTable(table).currentSnapshot();
      Long s0 = base != null ? base.snapshotId() : null;
      BranchStaging.createBranch(store.loadTable(table), branch, s0);
      txn.recordBranchTable(spark, table, s0);
    }
    appendToBranch(table, branch, file);
  }

  /** BEGIN SUBTRANSACTION over {@code tables}, each based at its current main snapshot. */
  private void beginWorker(TableIdentifier... tables) {
    List<SubtransactionOperationRESTResponse> ops = new java.util.ArrayList<>();
    for (TableIdentifier table : tables) {
      SubtransactionOperationRESTResponse op = mock(SubtransactionOperationRESTResponse.class);
      when(op.tableUuid()).thenReturn(TransactionManager.identToKey(table));
      when(op.baseSnapshotId()).thenReturn(store.loadTable(table).currentSnapshot().snapshotId());
      ops.add(op);
    }
    GetSubtransactionRESTResponse info = mock(GetSubtransactionRESTResponse.class);
    when(info.txnId()).thenReturn(7L);
    when(info.operations()).thenReturn(ops);
    when(polaris.getSubtransaction(anyLong(), anyString())).thenReturn(info);
    SubtransactionAttemptRESTResponse attempt = mock(SubtransactionAttemptRESTResponse.class);
    int number = ++attempts + 1; // attempts are numbered from 2
    when(attempt.attempt()).thenReturn(number);
    when(attempt.branch()).thenReturn("txn_attempt" + number);
    when(polaris.startSubtransactionAttempt(anyLong(), anyLong(), anyString())).thenReturn(attempt);
    txn.beginWorkerSubtransaction(spark, 42L, "subtok");
  }

  private List<String> savepointKeys() {
    return confStore.keySet().stream().filter(key -> key.contains("savepoint")).toList();
  }

  private void apply(TableCommit commit) {
    TableOperations ops = ((HasTableOperations) store.loadTable(commit.identifier())).operations();
    TableMetadata base = ops.refresh();
    commit.requirements().forEach(requirement -> requirement.validate(base));
    TableMetadata.Builder builder = TableMetadata.buildFrom(base);
    commit.updates().forEach(update -> update.applyTo(builder));
    ops.commit(base, builder.build());
  }

  private void appendToMain(TableIdentifier table, String file) {
    store.loadTable(table).newFastAppend().appendFile(file(file)).commit();
  }

  private void appendToBranch(TableIdentifier table, String branch, String file) {
    store.loadTable(table).newFastAppend().appendFile(file(file)).toBranch(branch).commit();
  }

  private static DataFile file(String name) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(name)
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }

  private Set<String> mainFiles(TableIdentifier table) {
    return files(store.loadTable(table).newScan());
  }

  private Set<String> branchFiles(TableIdentifier table, String branch) {
    return files(store.loadTable(table).newScan().useRef(branch));
  }

  private static Set<String> files(org.apache.iceberg.TableScan scan) {
    Set<String> paths = new HashSet<>();
    try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
      tasks.forEach(task -> paths.add(task.file().path().toString()));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return paths;
  }
}
