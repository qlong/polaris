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
package org.apache.polaris.core.catalog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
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
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Publishing a staging branch, applied the way a catalog applies a multi-table commit (check the
 * requirements, then apply the updates). Each test checks which data files {@code main} ends up
 * with.
 */
class BranchPublishTest {
  private static final String BRANCH = "txn_1";
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

  private Table table;

  @BeforeEach
  void setUp() {
    InMemoryCatalog catalog = new InMemoryCatalog();
    catalog.initialize("test", Map.of());
    catalog.createNamespace(Namespace.of("ns"));
    table =
        catalog.createTable(TableIdentifier.of("ns", "t"), SCHEMA, PartitionSpec.unpartitioned());
  }

  @Test
  void anAppendIsRebasedOntoAConcurrentAppend() {
    long s0 = append("a");
    branchAt(s0);
    long head = appendToBranch("mine");
    append("theirs");

    BranchPublish.TableChange change = publish(head, s0);

    assertThat(change.outcome()).isEqualTo(BranchPublish.Outcome.REBASED);
    assertThat(change.describe()).isEqualTo("rebased 1 append(s)");

    assertThat(mainFiles()).containsExactlyInAnyOrder("a", "mine", "theirs");
    assertThat(table.refs()).doesNotContainKey(BRANCH);
  }

  @Test
  void anAppendIsRebasedOntoAConcurrentDelete() {
    append("a");
    long s0 = append("b");
    branchAt(s0);
    long head = appendToBranch("mine");
    table.newDelete().deleteFile(file("a")).commit();

    publish(head, s0);

    assertThat(mainFiles()).containsExactlyInAnyOrder("b", "mine");
  }

  @Test
  void severalAppendsAreRebasedInOrder() {
    long s0 = append("a");
    branchAt(s0);
    appendToBranch("mine-1");
    long head = appendToBranch("mine-2");
    append("theirs");

    assertThat(publish(head, s0).rebasedAppends()).isEqualTo(2);

    assertThat(mainFiles()).containsExactlyInAnyOrder("a", "mine-1", "mine-2", "theirs");
  }

  @Test
  void anUnmovedMainIsFastForwardedToTheBranch() {
    long s0 = append("a");
    branchAt(s0);
    long head = appendToBranch("mine");

    assertThat(publish(head, s0).outcome()).isEqualTo(BranchPublish.Outcome.FAST_FORWARD);

    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(head);
    assertThat(mainFiles()).containsExactlyInAnyOrder("a", "mine");
  }

  @Test
  void aBranchWithAnAppendAndADeleteIsNotRebasedAndAppliesNothing() {
    long s0 = append("a");
    branchAt(s0);
    appendToBranch("mine");
    table.newDelete().deleteFile(file("a")).toBranch(BRANCH).commit();
    long head = table.refs().get(BRANCH).snapshotId();
    append("theirs");

    assertThatThrownBy(() -> publish(head, s0))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("only appends");

    assertThat(mainFiles()).containsExactlyInAnyOrder("a", "theirs");
    assertThat(table.refs()).containsKey(BRANCH);
  }

  @Test
  void aDeleteIsNotRebasedOntoAConcurrentCommit() {
    long s0 = append("a");
    branchAt(s0);
    table.newDelete().deleteFile(file("a")).toBranch(BRANCH).commit();
    long head = table.refs().get(BRANCH).snapshotId();
    append("theirs");

    assertThatThrownBy(() -> publish(head, s0))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("only appends");

    assertThat(mainFiles()).containsExactlyInAnyOrder("a", "theirs");
  }

  @Test
  void anUnwrittenBranchIsOnlyDropped() {
    long s0 = append("a");
    branchAt(s0);
    append("theirs");

    assertThat(publish(s0, s0).outcome()).isEqualTo(BranchPublish.Outcome.UNWRITTEN);

    assertThat(mainFiles()).containsExactlyInAnyOrder("a", "theirs");
    assertThat(table.refs()).doesNotContainKey(BRANCH);
  }

  @Test
  void aWriteToTheBranchAfterItWasFrozenMakesThePublishFail() {
    long s0 = append("a");
    branchAt(s0);
    long head = appendToBranch("mine");
    append("theirs");
    table.refresh();
    BranchPublish.TableChange change = BranchPublish.forTable(table, BRANCH, head, s0);
    appendToBranch("late");

    assertThatThrownBy(() -> apply(change)).isInstanceOf(CommitFailedException.class);

    assertThat(mainFiles()).containsExactlyInAnyOrder("a", "theirs");
  }

  @Test
  void aTableThatWasEmptyAtTheBaseIsRebasedOntoItsFirstConcurrentCommit() {
    // The branch of a table with no snapshot starts from a marked empty append.
    table
        .newFastAppend()
        .set(BranchPublish.BRANCH_START_PROPERTY, "true")
        .toBranch(BRANCH)
        .commit();
    long head = appendToBranch("mine");
    append("theirs");

    publish(head, null);

    assertThat(mainFiles()).containsExactlyInAnyOrder("mine", "theirs");
  }

  @Test
  void aTableThatGotDataAfterAnEmptyBaseIsRebasedWithoutItsStartingDelete() {
    // Empty at the read point, but data arrived before the branch was created: the branch starts
    // from that data and deletes it (marked), so the transaction sees an empty table.
    append("early");
    branchAt(table.currentSnapshot().snapshotId());
    table
        .newDelete()
        .deleteFile(file("early"))
        .set(BranchPublish.BRANCH_START_PROPERTY, "true")
        .toBranch(BRANCH)
        .commit();
    long head = appendToBranch("mine");
    append("theirs");

    assertThat(publish(head, null).rebasedAppends()).isEqualTo(1); // the marked delete is skipped

    assertThat(mainFiles()).containsExactlyInAnyOrder("early", "mine", "theirs");
  }

  private BranchPublish.TableChange publish(long head, Long base) {
    table.refresh();
    BranchPublish.TableChange change = BranchPublish.forTable(table, BRANCH, head, base);
    apply(change);
    return change;
  }

  /** Applies a change as the catalog would: requirements first, then all updates at once. */
  private void apply(BranchPublish.TableChange change) {
    TableOperations ops = ((HasTableOperations) table).operations();
    TableMetadata base = ops.refresh();
    change.requirements().forEach(requirement -> requirement.validate(base));
    TableMetadata.Builder builder = TableMetadata.buildFrom(base);
    change.updates().forEach(update -> update.applyTo(builder));
    ops.commit(base, builder.build());
    table.refresh();
  }

  private long append(String name) {
    table.newFastAppend().appendFile(file(name)).commit();
    return table.currentSnapshot().snapshotId();
  }

  private long appendToBranch(String name) {
    table.newFastAppend().appendFile(file(name)).toBranch(BRANCH).commit();
    return table.refs().get(BRANCH).snapshotId();
  }

  private void branchAt(long snapshotId) {
    table.manageSnapshots().createBranch(BRANCH, snapshotId).commit();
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
    table.refresh();
    Set<String> paths = new HashSet<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      tasks.forEach(task -> paths.add(task.file().location()));
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    return paths;
  }
}
