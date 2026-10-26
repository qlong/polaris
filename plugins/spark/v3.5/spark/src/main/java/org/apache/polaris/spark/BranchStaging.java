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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotRefType;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.ImmutableTableCommit;
import org.apache.iceberg.catalog.TableCommit;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.rest.RESTCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Branch-based staging. Each table written in a transaction gets an Iceberg branch created at the
 * transaction's base snapshot {@code S0}; the engine writes to it natively. Publish is ONE standard
 * REST multi-table commit that, per table, asserts {@code main == S0} and {@code branch == head},
 * fast-forwards {@code main} to the branch head, and drops the branch — so all tables land at one
 * catalog commit point or none do. If {@code main} moved and the transaction only appended, the
 * appends are rebased onto it instead ({@link BranchPublish}).
 *
 * <p>The asserts are built explicitly: {@code TableCommit.create(id, base, updated)} derives them
 * from a freshly loaded base and would assert the current {@code main}, hiding a conflict.
 */
final class BranchStaging {
  private static final Logger LOG = LoggerFactory.getLogger(BranchStaging.class);

  /** Publish attempts, when a rebase races another commit to main. */
  private static final int MAX_PUBLISH_ATTEMPTS = 4;

  private BranchStaging() {}

  /**
   * Creates {@code branch} at {@code s0} on the live table. A null {@code s0} means the table had
   * no snapshot at the transaction's base, so the branch must start out EMPTY. Iceberg refs need a
   * snapshot to point at, and Spark refuses to write to a branch that does not exist:
   *
   * <ul>
   *   <li>table still has no snapshot: an empty append creates the branch;
   *   <li>table gained data since (a concurrent writer): branch from the current snapshot, then
   *       delete everything on the branch, so the transaction does not see data newer than its
   *       base.
   * </ul>
   *
   * <p>Both snapshots carry {@link BranchPublish#BRANCH_START_PROPERTY}, so a publish that rebases
   * the transaction's appends onto {@code main} skips them.
   */
  static void createBranch(Table table, String branch, Long s0) {
    if (s0 != null) {
      table.manageSnapshots().createBranch(branch, s0).commit();
    } else if (table.currentSnapshot() == null) {
      table
          .newFastAppend()
          .set(BranchPublish.BRANCH_START_PROPERTY, "true")
          .toBranch(branch)
          .commit();
    } else {
      table.manageSnapshots().createBranch(branch, table.currentSnapshot().snapshotId()).commit();
      table
          .newDelete()
          .deleteFromRowFilter(Expressions.alwaysTrue())
          .set(BranchPublish.BRANCH_START_PROPERTY, "true")
          .toBranch(branch)
          .commit();
    }
  }

  /**
   * Publishes every table's branch in one atomic bundle (see {@link BranchPublish}). Tables whose
   * branch never moved (loaded for write but not written) only drop the branch. A table whose
   * {@code main} moved since {@code S0} has its appends cherry-picked onto the new {@code main}; if
   * {@code main} moves again before the bundle lands, it is rebuilt and retried.
   *
   * @throws org.apache.iceberg.exceptions.CommitFailedException if a table's {@code main} moved and
   *     the transaction changed it with more than appends; nothing is applied
   */
  static Map<TableIdentifier, BranchPublish.TableChange> publish(
      Catalog catalog, String branch, Map<TableIdentifier, Long> s0ByTable) {
    for (int attempt = 1; ; attempt++) {
      // Building fails at once if a change cannot be rebased; only the commit race is retried.
      Map<TableIdentifier, BranchPublish.TableChange> changes = changes(catalog, branch, s0ByTable);
      List<TableCommit> commits = new ArrayList<>();
      changes.forEach((ident, change) ->
          commits.add(
              ImmutableTableCommit.builder()
                  .identifier(ident)
                  .requirements(change.requirements())
                  .updates(change.updates())
                  .build()));
      try {
        rest(catalog).commitTransaction(commits);
        return changes;
      } catch (CommitFailedException e) {
        if (attempt >= MAX_PUBLISH_ATTEMPTS) {
          throw e;
        }
        LOG.info(
            "Publishing branch {} raced another commit (attempt {}/{}), rebuilding: {}",
            branch,
            attempt,
            MAX_PUBLISH_ATTEMPTS,
            e.getMessage());
      }
    }
  }

  private static Map<TableIdentifier, BranchPublish.TableChange> changes(
      Catalog catalog, String branch, Map<TableIdentifier, Long> s0ByTable) {
    Map<TableIdentifier, BranchPublish.TableChange> changes = new LinkedHashMap<>();
    for (Map.Entry<TableIdentifier, Long> entry : s0ByTable.entrySet()) {
      TableIdentifier ident = entry.getKey();
      Table table = catalog.loadTable(ident);
      changes.put(
          ident,
          BranchPublish.forTable(table, branch, head(table, ident, branch), entry.getValue()));
    }
    return changes;
  }

  /**
   * Rolls {@code branch} back in one atomic bundle (ROLLBACK TO SAVEPOINT): each table in {@code
   * resetTo} has its branch moved back to the given snapshot, and each table in {@code drop} loses
   * the branch. Every change asserts the branch is still at the head just read, so a concurrent
   * write to it fails the rollback instead of being lost silently.
   */
  static void reset(
      Catalog catalog,
      String branch,
      Map<TableIdentifier, Long> resetTo,
      Iterable<TableIdentifier> drop) {
    List<TableCommit> commits = new ArrayList<>();
    for (Map.Entry<TableIdentifier, Long> entry : resetTo.entrySet()) {
      long head = head(catalog, entry.getKey(), branch);
      if (head != entry.getValue()) {
        commits.add(
            ImmutableTableCommit.builder()
                .identifier(entry.getKey())
                .addRequirements(new UpdateRequirement.AssertRefSnapshotID(branch, head))
                .addUpdates(
                    new MetadataUpdate.SetSnapshotRef(
                        branch, entry.getValue(), SnapshotRefType.BRANCH, null, null, null))
                .build());
      }
    }
    for (TableIdentifier ident : drop) {
      commits.add(
          ImmutableTableCommit.builder()
              .identifier(ident)
              .addRequirements(
                  new UpdateRequirement.AssertRefSnapshotID(branch, head(catalog, ident, branch)))
              .addUpdates(new MetadataUpdate.RemoveSnapshotRef(branch))
              .build());
    }
    if (!commits.isEmpty()) {
      rest(catalog).commitTransaction(commits);
    }
  }

  /** The current head of {@code branch} on {@code ident}. */
  static long head(Catalog catalog, TableIdentifier ident, String branch) {
    return head(catalog.loadTable(ident), ident, branch);
  }

  private static long head(Table table, TableIdentifier ident, String branch) {
    SnapshotRef ref = table.refs().get(branch);
    if (ref == null) {
      throw new IllegalStateException("Staging branch " + branch + " missing on " + ident);
    }
    return ref.snapshotId();
  }

  /** Drops the staging branch from every table in one bundle; missing branches are skipped. */
  static void drop(Catalog catalog, String branch, Iterable<TableIdentifier> tables) {
    List<TableCommit> commits = new ArrayList<>();
    for (TableIdentifier ident : tables) {
      if (catalog.loadTable(ident).refs().containsKey(branch)) {
        commits.add(
            ImmutableTableCommit.builder()
                .identifier(ident)
                .addUpdates(new MetadataUpdate.RemoveSnapshotRef(branch))
                .build());
      }
    }
    if (!commits.isEmpty()) {
      rest(catalog).commitTransaction(commits);
    }
  }

  private static RESTCatalog rest(Catalog catalog) {
    if (catalog instanceof RESTCatalog restCatalog) {
      return restCatalog;
    }
    throw new IllegalStateException(
        "Branch staging needs the REST catalog for multi-table commits; got "
            + catalog.getClass().getName()
            + " (set cache-enabled=false)");
  }
}
