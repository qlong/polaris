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
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotRefType;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.SnapshotUtil;
import org.jspecify.annotations.Nullable;

/**
 * One table's part of a branch-staged transaction's atomic publish: the requirements and updates
 * that move {@code main} to the transaction's staging branch and drop the branch. Used by the Spark
 * plugin (single-session COMMIT) and by the server (fan-out COMMIT), so both publish alike.
 *
 * <ul>
 *   <li>Branch not written ({@code head == base}): only drop the branch. No write, no conflict.
 *   <li>{@code main} still at {@code base}: fast-forward {@code main} to the branch head.
 *   <li>{@code main} moved and {@code rebase} is off (REPEATABLE READ): the fast-forward still
 *       asserts {@code main == base}, so the catalog rejects it and nothing is applied.
 *   <li>{@code main} moved and {@code rebase} is on (READ COMMITTED): cherry-pick the branch's own
 *       snapshots onto the current {@code main}, as a plain Iceberg append would retry. Iceberg
 *       allows this for appends and for dynamic overwrites of untouched partitions; anything else
 *       (a DELETE, UPDATE or MERGE) fails with {@link CommitFailedException}. The cherry-picked
 *       snapshots are written as new metadata but not committed; the returned updates carry them.
 * </ul>
 *
 * <p>Every result asserts the branch is still at {@code head}, so a write that lands on the branch
 * after it was frozen makes the publish fail instead of slipping in.
 *
 * <p>This is a copy of {@code org.apache.polaris.core.catalog.BranchPublish} in {@code
 * polaris-core}, which the Spark plugin deliberately does not depend on. Keep both copies in sync.
 */
public final class BranchPublish {
  private BranchPublish() {}

  /** Requirements and updates for one table, ready for a multi-table commit. */
  public record TableChange(List<UpdateRequirement> requirements, List<MetadataUpdate> updates) {}

  /**
   * @param table the live table, freshly loaded; a rebase writes its new snapshots through it
   * @param branch the staging branch
   * @param head the branch head to publish (asserted)
   * @param base the snapshot the branch started from ({@code S0}); null if the table had none
   * @param rebase whether a moved {@code main} may be rebased onto (READ COMMITTED)
   * @throws CommitFailedException if a rebase is needed but cannot be done
   */
  public static TableChange forTable(
      Table table, String branch, long head, @Nullable Long base, boolean rebase) {
    List<UpdateRequirement> requirements = new ArrayList<>();
    List<MetadataUpdate> updates = new ArrayList<>();
    requirements.add(new UpdateRequirement.AssertRefSnapshotID(branch, head));
    Snapshot main = table.currentSnapshot();
    Long mainId = main != null ? main.snapshotId() : null;
    boolean written = base == null || head != base;
    if (!written) {
      // Loaded for write but never written: nothing to publish, and nothing to conflict with.
      updates.add(new MetadataUpdate.RemoveSnapshotRef(branch));
      return new TableChange(requirements, updates);
    }
    if (!rebase || Objects.equals(mainId, base)) {
      // Null base: the table had no snapshot, so main must still not exist (null asserts absence).
      requirements.add(new UpdateRequirement.AssertRefSnapshotID(SnapshotRef.MAIN_BRANCH, base));
      updates.add(
          new MetadataUpdate.SetSnapshotRef(
              SnapshotRef.MAIN_BRANCH, head, SnapshotRefType.BRANCH, null, null, null));
    } else {
      requirements.add(new UpdateRequirement.AssertRefSnapshotID(SnapshotRef.MAIN_BRANCH, mainId));
      updates.addAll(rebase(table, head, base, main));
    }
    updates.add(new MetadataUpdate.RemoveSnapshotRef(branch));
    return new TableChange(requirements, updates);
  }

  private static List<MetadataUpdate> rebase(
      Table table, long head, @Nullable Long base, @Nullable Snapshot main) {
    if (main == null) {
      throw new CommitFailedException(
          "Cannot rebase %s: its main branch was removed since the transaction began",
          table.name());
    }
    // The branch's own snapshots: from the head back to the base, or to the first snapshot that is
    // already in main's history. Oldest first.
    Set<Long> mainHistory = new HashSet<>(SnapshotUtil.ancestorIds(main, table::snapshot));
    List<Snapshot> own = new ArrayList<>();
    for (Snapshot s = table.snapshot(head);
        s != null && !Objects.equals(s.snapshotId(), base) && !mainHistory.contains(s.snapshotId());
        s = s.parentId() != null ? table.snapshot(s.parentId()) : null) {
      own.add(s);
    }
    Collections.reverse(own);
    Transaction txn = table.newTransaction();
    try {
      for (Snapshot s : own) {
        if (isEmptyAppend(s)) {
          continue; // created only to start an empty branch
        }
        txn.manageSnapshots().cherrypick(s.snapshotId()).commit();
      }
    } catch (ValidationException e) {
      throw new CommitFailedException(
          e,
          "Cannot rebase %s onto a concurrent commit (only appends can be): %s",
          table.name(),
          e.getMessage());
    }
    return ((BaseTransaction) txn).currentMetadata().changes();
  }

  private static boolean isEmptyAppend(Snapshot snapshot) {
    return DataOperations.APPEND.equals(snapshot.operation())
        && PropertyUtil.propertyAsInt(snapshot.summary(), SnapshotSummary.ADDED_FILES_PROP, 0) == 0;
  }
}
