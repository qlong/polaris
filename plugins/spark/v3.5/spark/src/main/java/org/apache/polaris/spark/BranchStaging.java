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
import java.util.List;
import java.util.Map;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.ImmutableTableCommit;
import org.apache.iceberg.catalog.TableCommit;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.rest.RESTCatalog;

/**
 * Branch-based staging. Each table written in a transaction gets an Iceberg branch created at the
 * transaction's base snapshot {@code S0}; the engine writes to it natively. Publish is ONE standard
 * REST multi-table commit that, per table, asserts {@code main == S0} and {@code branch == head},
 * fast-forwards {@code main} to the branch head, and drops the branch — so all tables land at one
 * catalog commit point or none do. Under READ COMMITTED a moved {@code main} is rebased onto
 * instead (appends only; {@link BranchPublish}).
 *
 * <p>The asserts are built explicitly: {@code TableCommit.create(id, base, updated)} derives them
 * from a freshly loaded base and would assert the current {@code main}, hiding a conflict.
 */
final class BranchStaging {
  /** Publish attempts under READ COMMITTED, where a rebase may race another commit to main. */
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
   *       base. Publish then fails its "main must not exist" check, as it should.
   * </ul>
   */
  static void createBranch(Table table, String branch, Long s0) {
    if (s0 != null) {
      table.manageSnapshots().createBranch(branch, s0).commit();
    } else if (table.currentSnapshot() == null) {
      table.newFastAppend().toBranch(branch).commit();
    } else {
      table.manageSnapshots().createBranch(branch, table.currentSnapshot().snapshotId()).commit();
      table.newDelete().deleteFromRowFilter(Expressions.alwaysTrue()).toBranch(branch).commit();
    }
  }

  /**
   * Publishes every table's branch in one atomic bundle (see {@link BranchPublish}). Tables whose
   * branch never moved (loaded for write but not written) only drop the branch. With {@code rebase}
   * (READ COMMITTED), a table whose {@code main} moved since {@code S0} has its appends
   * cherry-picked onto the new {@code main}; the bundle is rebuilt and retried if {@code main}
   * moves again meanwhile.
   *
   * @throws org.apache.iceberg.exceptions.CommitFailedException if a table's {@code main} moved and
   *     the change cannot be rebased (or {@code rebase} is off); nothing is applied
   */
  static void publish(
      Catalog catalog, String branch, Map<TableIdentifier, Long> s0ByTable, boolean rebase) {
    for (int attempt = 1; ; attempt++) {
      try {
        rest(catalog).commitTransaction(bundle(catalog, branch, s0ByTable, rebase));
        return;
      } catch (CommitFailedException e) {
        if (!rebase || attempt >= MAX_PUBLISH_ATTEMPTS) {
          throw e;
        }
      }
    }
  }

  private static List<TableCommit> bundle(
      Catalog catalog, String branch, Map<TableIdentifier, Long> s0ByTable, boolean rebase) {
    List<TableCommit> commits = new ArrayList<>();
    for (Map.Entry<TableIdentifier, Long> entry : s0ByTable.entrySet()) {
      TableIdentifier ident = entry.getKey();
      Table table = catalog.loadTable(ident);
      SnapshotRef ref = table.refs().get(branch);
      if (ref == null) {
        throw new IllegalStateException("Staging branch " + branch + " missing on " + ident);
      }
      BranchPublish.TableChange change =
          BranchPublish.forTable(table, branch, ref.snapshotId(), entry.getValue(), rebase);
      commits.add(
          ImmutableTableCommit.builder()
              .identifier(ident)
              .requirements(change.requirements())
              .updates(change.updates())
              .build());
    }
    return commits;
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
