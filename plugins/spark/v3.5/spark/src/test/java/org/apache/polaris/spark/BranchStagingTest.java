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
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableCommit;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The publish's retry loop: when {@code main} moves again between building a rebase and committing
 * it, the bundle is rebuilt on the newer {@code main}; a change that cannot be rebased is not
 * retried. The REST catalog is mocked over an in-memory catalog and applies each bundle the way a
 * catalog does (requirements first, then updates).
 */
class BranchStagingTest {
  private static final String BRANCH = "txn_1";
  private static final TableIdentifier IDENT = TableIdentifier.of("ns", "t");

  private InMemoryCatalog store;
  private RESTCatalog rest;
  private final AtomicInteger commitCalls = new AtomicInteger();

  @BeforeEach
  void setUp() {
    store = new InMemoryCatalog();
    store.initialize("test", Map.of());
    store.createNamespace(Namespace.of("ns"));
    store.createTable(
        IDENT,
        new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
        PartitionSpec.unpartitioned());
    rest = mock(RESTCatalog.class);
    when(rest.loadTable(any(TableIdentifier.class)))
        .thenAnswer(inv -> store.loadTable(inv.getArgument(0)));
  }

  @Test
  void aRebaseIsRebuiltOnTheNewerMainWhenMainMovesAgain() {
    long s0 = append("a");
    branchAt(s0);
    appendToBranch("mine");
    append("theirs-1");
    // The first bundle is built on theirs-1; another writer commits before it lands.
    onCommit(call -> call == 1 ? () -> append("theirs-2") : () -> {});

    BranchStaging.publish(rest, BRANCH, Map.of(IDENT, s0));

    assertThat(commitCalls.get()).isEqualTo(2);
    assertThat(mainFiles()).containsExactlyInAnyOrder("a", "mine", "theirs-1", "theirs-2");
    assertThat(table().refs()).doesNotContainKey(BRANCH);
  }

  @Test
  void thePublishGivesUpAfterFourAttempts() {
    long s0 = append("a");
    branchAt(s0);
    appendToBranch("mine");
    append("theirs");
    // Another writer always gets in first.
    onCommit(call -> () -> append("theirs-" + call));

    assertThatThrownBy(() -> BranchStaging.publish(rest, BRANCH, Map.of(IDENT, s0)))
        .isInstanceOf(CommitFailedException.class);

    assertThat(commitCalls.get()).isEqualTo(4);
    assertThat(mainFiles()).doesNotContain("mine");
    assertThat(table().refs()).containsKey(BRANCH);
  }

  @Test
  void aChangeThatCannotBeRebasedIsNotRetried() {
    long s0 = append("a");
    branchAt(s0);
    table().newDelete().deleteFile(file("a")).toBranch(BRANCH).commit();
    append("theirs");

    assertThatThrownBy(() -> BranchStaging.publish(rest, BRANCH, Map.of(IDENT, s0)))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("only appends");

    verify(rest, never()).commitTransaction(anyList());
    assertThat(mainFiles()).containsExactlyInAnyOrder("a", "theirs");
  }

  @Test
  void anUncontendedPublishCommitsOnce() {
    long s0 = append("a");
    branchAt(s0);
    appendToBranch("mine");
    onCommit(call -> () -> {});

    BranchStaging.publish(rest, BRANCH, Map.of(IDENT, s0));

    verify(rest, times(1)).commitTransaction(anyList());
    assertThat(mainFiles()).containsExactlyInAnyOrder("a", "mine");
  }

  @Test
  void aResetMovesEveryBranchBackOrDropsItInOneCommit() {
    TableIdentifier other = TableIdentifier.of("ns", "other");
    store.createTable(
        other,
        new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
        PartitionSpec.unpartitioned());
    long s0 = append("a");
    branchAt(s0);
    appendToBranch("kept");
    long saved = table().refs().get(BRANCH).snapshotId();
    appendToBranch("undone");
    store.loadTable(other).newFastAppend().toBranch(BRANCH).commit();
    onCommit(call -> () -> {});

    BranchStaging.reset(rest, BRANCH, Map.of(IDENT, saved), List.of(other));

    verify(rest, times(1)).commitTransaction(anyList());
    assertThat(table().refs().get(BRANCH).snapshotId()).isEqualTo(saved);
    assertThat(store.loadTable(other).refs()).doesNotContainKey(BRANCH);
  }

  @Test
  void aResetFailsIfTheBranchMovesBeforeItLands() {
    long s0 = append("a");
    branchAt(s0);
    long saved = table().refs().get(BRANCH).snapshotId();
    appendToBranch("undone");
    // Another write lands on the branch between reading its head and committing the reset.
    onCommit(call -> () -> appendToBranch("late"));

    assertThatThrownBy(() -> BranchStaging.reset(rest, BRANCH, Map.of(IDENT, saved), List.of()))
        .isInstanceOf(CommitFailedException.class);

    assertThat(table().refs().get(BRANCH).snapshotId()).isNotEqualTo(saved);
  }

  /** On the n-th commit call, runs {@code before.apply(n)} and then applies the bundle. */
  private void onCommit(java.util.function.IntFunction<Runnable> before) {
    doAnswer(
            inv -> {
              int call = commitCalls.incrementAndGet();
              before.apply(call).run();
              List<TableCommit> commits = inv.getArgument(0);
              commits.forEach(this::apply);
              return null;
            })
        .when(rest)
        .commitTransaction(anyList());
  }

  private void apply(TableCommit commit) {
    TableOperations ops = ((HasTableOperations) store.loadTable(commit.identifier())).operations();
    TableMetadata base = ops.refresh();
    commit.requirements().forEach(requirement -> requirement.validate(base));
    TableMetadata.Builder builder = TableMetadata.buildFrom(base);
    commit.updates().forEach(update -> update.applyTo(builder));
    ops.commit(base, builder.build());
  }

  private Table table() {
    return store.loadTable(IDENT);
  }

  private long append(String name) {
    Table table = table();
    table.newFastAppend().appendFile(file(name)).commit();
    return table.currentSnapshot().snapshotId();
  }

  private void appendToBranch(String name) {
    table().newFastAppend().appendFile(file(name)).toBranch(BRANCH).commit();
  }

  private void branchAt(long snapshotId) {
    table().manageSnapshots().createBranch(BRANCH, snapshotId).commit();
  }

  private static DataFile file(String name) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(name)
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }

  private Set<String> mainFiles() {
    Set<String> paths = new HashSet<>();
    try (CloseableIterable<FileScanTask> tasks = table().newScan().planFiles()) {
      tasks.forEach(task -> paths.add(task.file().path().toString()));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return paths;
  }
}
