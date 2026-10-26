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

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.arrow.util.VisibleForTesting;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.spark.SparkUtil;
import org.apache.iceberg.spark.SupportsReplaceView;
import org.apache.iceberg.spark.source.SparkTable;
import org.apache.polaris.spark.utils.PolarisCatalogSpark3Utils;
import org.apache.polaris.spark.utils.PolarisCatalogUtils;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchProcedureException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.ViewAlreadyExistsException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableWritePrivilege;
import org.apache.spark.sql.connector.catalog.View;
import org.apache.spark.sql.connector.catalog.ViewCatalog;
import org.apache.spark.sql.connector.iceberg.catalog.Procedure;
import org.apache.spark.sql.connector.iceberg.catalog.ProcedureCatalog;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/** Spark 3.5 SparkCatalog implementation. */
public class SparkCatalog extends BasePolarisSparkCatalog
    implements ViewCatalog, SupportsReplaceView, ProcedureCatalog {
  @VisibleForTesting TransactionManager txnManager = null;

  @Override
  protected PolarisCatalogUtils createCatalogUtils() {
    return new PolarisCatalogSpark3Utils();
  }

  @Override
  public Procedure loadProcedure(Identifier ident) throws NoSuchProcedureException {
    return this.icebergsSparkCatalog.loadProcedure(ident);
  }

  @Override
  public void initialize(String name, CaseInsensitiveStringMap options) {
    super.initialize(name, options);
    this.txnManager = new TransactionManager(restCatalog, name);
    this.txnManager.setIcebergCatalog(this.icebergsSparkCatalog.icebergCatalog());
  }

  /**
   * Spark calls this overload when it loads a table to write it (INSERT / UPDATE / DELETE / MERGE).
   * In a single-session transaction this is where the transaction's staging branch is created, so
   * plain reads never create branches.
   */
  @Override
  public Table loadTable(Identifier ident, Set<TableWritePrivilege> writePrivileges)
      throws NoSuchTableException {
    org.apache.spark.sql.SparkSession spark = org.apache.spark.sql.SparkSession.active();
    if (txnManager.isBranchMode(spark)) {
      TableIdentifier icebergIdent = toIcebergIdentifier(ident);
      if (!txnManager.isBranchTable(spark, icebergIdent)) {
        createStagingBranch(spark, ident, icebergIdent);
      }
      return loadBranchTable(ident, txnManager.txnBranch(spark));
    }
    if (txnManager.isBranchFanOut(spark)) {
      throw new IllegalStateException(
          "This transaction stages its writes in subtransactions; write "
              + ident
              + " from a subtransaction (CREATE SUBTRANSACTION FOR ...), not from the coordinator.");
    }
    return loadTable(ident);
  }

  /**
   * Creates the transaction's staging branch on {@code ident} at base snapshot S0: the pinned
   * snapshot under REPEATABLE_READ (so the branch reads exactly what the transaction already
   * reads), the latest {@code main} under READ_COMMITTED. S0 is null when the table had no snapshot
   * at that point; the branch then starts from an empty snapshot, and publish requires {@code main}
   * to still not exist.
   */
  private void createStagingBranch(
      org.apache.spark.sql.SparkSession spark, Identifier ident, TableIdentifier icebergIdent)
      throws NoSuchTableException {
    org.apache.iceberg.Table live = liveIcebergTable(ident);
    Optional<String> pinnedLocation = resolvePinned(spark, ident, icebergIdent);
    org.apache.iceberg.Snapshot base;
    if (pinnedLocation.isPresent()) {
      Configuration conf = SparkUtil.hadoopConfCatalogOverrides(spark, catalogName);
      base =
          TableMetadataParser.read(new HadoopFileIO(conf), pinnedLocation.get()).currentSnapshot();
    } else {
      base = live.currentSnapshot();
    }
    Long s0 = base != null ? base.snapshotId() : null;
    String branch = txnManager.txnBranch(spark);
    BranchStaging.createBranch(live, branch, s0);
    txnManager.recordBranchTable(spark, icebergIdent, s0);
    System.out.println("Staging branch " + branch + " created on " + icebergIdent + " at " + s0);
  }

  /**
   * The transaction's pinned metadata location for {@code icebergIdent}, if any. A table the read
   * point cannot see surfaces as Spark's {@link NoSuchTableException}, which Spark's own existence
   * checks (e.g. CREATE TABLE inside a transaction) understand; Iceberg's exception is a different
   * type and would escape them.
   */
  private Optional<String> resolvePinned(
      org.apache.spark.sql.SparkSession spark, Identifier ident, TableIdentifier icebergIdent)
      throws NoSuchTableException {
    try {
      return txnManager.resolveMetadataLocation(spark, icebergIdent);
    } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
      throw new NoSuchTableException(ident);
    }
  }

  /**
   * Iceberg's own Spark table bound to {@code branch}: native reads, writes and retries. Built
   * directly rather than through Iceberg's {@code db.t.branch_<name>} identifier, which first looks
   * {@code branch_<name>} up as a table and logs a 404 on every load. The factory differs by
   * version: {@code SparkTable.create(Table, String)} from Iceberg 1.11, the {@code (Table, String,
   * boolean)} constructor before.
   */
  private Table loadBranchTable(Identifier ident, String branch) throws NoSuchTableException {
    org.apache.iceberg.Table table = liveIcebergTable(ident);
    try {
      try {
        return (Table)
            SparkTable.class
                .getMethod("create", org.apache.iceberg.Table.class, String.class)
                .invoke(null, table, branch);
      } catch (NoSuchMethodException e) {
        return SparkTable.class
            .getConstructor(org.apache.iceberg.Table.class, String.class, boolean.class)
            .newInstance(table, branch, true);
      }
    } catch (java.lang.reflect.InvocationTargetException e) {
      if (e.getCause() instanceof RuntimeException runtime) {
        throw runtime; // e.g. the branch does not exist
      }
      throw new IllegalStateException("Cannot bind " + ident + " to branch " + branch, e);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("No SparkTable factory for branch " + branch, e);
    }
  }

  private org.apache.iceberg.Table liveIcebergTable(Identifier ident) throws NoSuchTableException {
    Table table = this.icebergsSparkCatalog.loadTable(ident);
    if (table instanceof SparkTable sparkTable) {
      return sparkTable.table();
    }
    throw new IllegalStateException("Branch staging supports Iceberg tables only: " + ident);
  }

  @Override
  public Table loadTable(Identifier ident) throws NoSuchTableException {
    org.apache.spark.sql.SparkSession spark = org.apache.spark.sql.SparkSession.active();
    TableIdentifier icebergIdent = toIcebergIdentifier(ident);
    // Branch staging: a table already written in this transaction is served from its staging
    // branch (read-your-own-writes).
    if (txnManager.isBranchMode(spark) && txnManager.isBranchTable(spark, icebergIdent)) {
      return loadBranchTable(ident, txnManager.txnBranch(spark));
    }
    // Fan-out worker: its own tables are read and written on the attempt's branch; other tables
    // fall through to the parent's pinned snapshot below.
    Optional<String> workerBranch = txnManager.workerBranch(spark);
    if (workerBranch.isPresent() && txnManager.isWorkerTable(spark, icebergIdent)) {
      return loadBranchTable(ident, workerBranch.get());
    }
    Optional<String> metadataLocation = resolvePinned(spark, ident, icebergIdent);

    if (metadataLocation.isPresent()) {
      // A pinned read (REPEATABLE_READ, an attached snapshot, or a worker reading a table it does
      // not own) is read-only: writes reach a table through the write-privilege loadTable overload,
      // which switches it to its branch.
      Configuration conf = SparkUtil.hadoopConfCatalogOverrides(spark, catalogName);
      HadoopFileIO fileIO = new HadoopFileIO(conf);
      TableMetadata pinnedMetadata = TableMetadataParser.read(fileIO, metadataLocation.get());
      return newStaticPinnedTable(ident, pinnedMetadata, fileIO);
    }

    return super.loadTable(ident);
  }

  /**
   * Builds a self-contained, read-only Spark table pinned to {@code pinnedMetadata}. Backed by a
   * {@link StaticTableOperations}, it holds no handle to the live table and never re-fetches server
   * state.
   */
  private Table newStaticPinnedTable(
      Identifier ident, TableMetadata pinnedMetadata, HadoopFileIO fileIO) {
    LocationProvider locationProvider =
        LocationProviders.locationsFor(pinnedMetadata.location(), pinnedMetadata.properties());
    StaticTableOperations ops = new StaticTableOperations(pinnedMetadata, fileIO, locationProvider);
    org.apache.iceberg.Table icebergTable =
        new BaseTable(ops, ident.namespace()[ident.namespace().length - 1] + "." + ident.name());
    return newSparkTable(icebergTable);
  }

  /**
   * Constructs a SparkTable from an Iceberg Table, handling both Iceberg 1.10 (compile-time,
   * SparkTable(Table, boolean)) and 1.12+ (runtime, SparkTable(Table)).
   */
  private static Table newSparkTable(org.apache.iceberg.Table icebergTable) {
    try {
      // Iceberg 1.12+: single-arg constructor
      return SparkTable.class
          .getConstructor(org.apache.iceberg.Table.class)
          .newInstance(icebergTable);
    } catch (java.lang.NoSuchMethodException e) {
      // Iceberg 1.10: SparkTable(Table, boolean refreshEagerly)
      try {
        return SparkTable.class
            .getConstructor(org.apache.iceberg.Table.class, boolean.class)
            .newInstance(icebergTable, true);
      } catch (ReflectiveOperationException ex) {
        throw new RuntimeException("Cannot instantiate SparkTable — no compatible constructor", ex);
      }
    } catch (ReflectiveOperationException e) {
      throw new RuntimeException("Cannot instantiate SparkTable", e);
    }
  }

  private static TableIdentifier toIcebergIdentifier(Identifier ident) {
    return TableIdentifier.of(
        org.apache.iceberg.catalog.Namespace.of(ident.namespace()), ident.name());
  }

  @Override
  public View createView(
      Identifier ident,
      String sql,
      String currentCatalog,
      String[] currentNamespace,
      StructType schema,
      String[] queryColumnNames,
      String[] columnAliases,
      String[] columnComments,
      Map<String, String> properties)
      throws ViewAlreadyExistsException, NoSuchNamespaceException {
    return this.icebergsSparkCatalog.createView(
        ident,
        sql,
        currentCatalog,
        currentNamespace,
        schema,
        queryColumnNames,
        columnAliases,
        columnComments,
        properties);
  }
}
