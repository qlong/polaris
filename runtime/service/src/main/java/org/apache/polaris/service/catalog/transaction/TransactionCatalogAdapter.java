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
package org.apache.polaris.service.catalog.transaction;

import jakarta.enterprise.context.RequestScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.catalog.BranchPublish;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.persistence.relational.jdbc.JdbcTransactionPersistence;
import org.apache.polaris.persistence.relational.jdbc.JdbcTransactionPersistence.OperationRow;
import org.apache.polaris.persistence.relational.jdbc.JdbcTransactionPersistence.TransactionRow;
import org.apache.polaris.persistence.relational.jdbc.JdbcTransactionPersistence.TxnSnapshotRow;
import org.apache.polaris.service.catalog.CatalogPrefixParser;
import org.apache.polaris.service.catalog.api.PolarisCatalogTransactionApiService;
import org.apache.polaris.service.catalog.common.CatalogAdapter;
import org.apache.polaris.service.catalog.iceberg.IcebergCatalogHandler;
import org.apache.polaris.service.catalog.iceberg.IcebergCatalogHandlerFactory;
import org.apache.polaris.service.transaction.TransactionService;
import org.apache.polaris.service.types.BeginTransactionRequest;
import org.apache.polaris.service.types.CreateSubtransactionRequest;
import org.apache.polaris.service.types.CreateTransactionSnapshotRequest;
import org.apache.polaris.service.types.RenewLeaseRequest;
import org.apache.polaris.service.types.RollbackSubtransactionRequest;
import org.apache.polaris.service.types.Subtransaction;
import org.apache.polaris.service.types.SubtransactionAttempt;
import org.apache.polaris.service.types.SubtransactionOperation;
import org.apache.polaris.service.types.SubtransactionStatus;
import org.apache.polaris.service.types.Transaction;
import org.apache.polaris.service.types.TransactionIsolation;
import org.apache.polaris.service.types.TransactionSnapshot;
import org.apache.polaris.service.types.TransactionStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * REST adapter implementing the Transaction API endpoints.
 *
 * <p>Builds a per-request {@link TransactionService} after authorizing catalog access via {@link
 * IcebergCatalogHandler}.
 */
@RequestScoped
public class TransactionCatalogAdapter
    implements PolarisCatalogTransactionApiService, CatalogAdapter {

  private static final Logger LOGGER = LoggerFactory.getLogger(TransactionCatalogAdapter.class);

  /** Publish attempts, when a rebase races another commit to main. */
  private static final int MAX_PUBLISH_ATTEMPTS = 4;

  private final CatalogPrefixParser prefixParser;
  private final IcebergCatalogHandlerFactory handlerFactory;

  @Inject
  public TransactionCatalogAdapter(
      CatalogPrefixParser prefixParser, IcebergCatalogHandlerFactory handlerFactory) {
    this.prefixParser = prefixParser;
    this.handlerFactory = handlerFactory;
  }

  private TransactionService openTxnService(SecurityContext securityContext, String prefix) {
    PolarisPrincipal principal = validatePrincipal(securityContext);
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    IcebergCatalogHandler handler = handlerFactory.createHandler(catalogName, principal);
    try {
      handler.listNamespaces(Namespace.of(), null, null);
      return handler.newTransactionServiceForCatalog();
    } finally {
      try {
        handler.close();
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
  }

  /**
   * Returns the numeric entity ID string (matching {@code committed_table_snapshots.table_uuid})
   * for the given table identifier.
   */
  private String resolveTableEntityId(
      IcebergCatalogHandlerFactory factory,
      String catalogName,
      PolarisPrincipal principal,
      String tableIdentifierStr) {
    String[] parts = tableIdentifierStr.split("\\.");
    if (parts.length < 2) {
      throw new jakarta.ws.rs.BadRequestException(
          "Invalid table_identifier '" + tableIdentifierStr + "': expected 'namespace.table'");
    }
    TableIdentifier tableId =
        TableIdentifier.of(
            Namespace.of(Arrays.copyOf(parts, parts.length - 1)), parts[parts.length - 1]);
    IcebergCatalogHandler tableHandler = factory.createHandler(catalogName, principal);
    try {
      tableHandler.loadTable(tableId, Optional.empty());
      return tableHandler.resolveTableEntityId(tableId);
    } finally {
      try {
        tableHandler.close();
      } catch (Exception ignored) {
      }
    }
  }

  @Override
  public Response createTransactionSnapshot(
      String prefix,
      CreateTransactionSnapshotRequest createTransactionSnapshotRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    int lease = createTransactionSnapshotRequest.getLeaseSeconds();
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      TransactionService.MintedSnapshot minted = txnService.createTransactionSnapshot(lease);
      // Standalone read snapshot: handle-only, no server row. The handle is opaque, so its position
      // is not returned; there is no expires_at because retention is governed globally by the
      // reaper's read_floor TTL.
      return Response.ok(new TransactionSnapshot(minted.handle(), null)).build();
    } catch (SQLException e) {
      return serverError("createTransactionSnapshot failed", e);
    }
  }

  @Override
  public Response getTransactionSnapshot(
      String prefix,
      Long txnSnapshotId,
      RealmContext realmContext,
      SecurityContext securityContext) {
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      TxnSnapshotRow snap = txnService.getTransactionSnapshot(txnSnapshotId);
      return Response.ok(toSnapshot(txnService, snap)).build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (SQLException e) {
      return serverError("getTransactionSnapshot failed", e);
    }
  }

  @Override
  public Response releaseTransactionSnapshot(
      String prefix,
      Long txnSnapshotId,
      RealmContext realmContext,
      SecurityContext securityContext) {
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      txnService.releaseTransactionSnapshot(txnSnapshotId);
      return Response.noContent().build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (SQLException e) {
      return serverError("releaseTransactionSnapshot failed", e);
    }
  }

  @Override
  public Response renewTransactionSnapshot(
      String prefix,
      Long txnSnapshotId,
      RenewLeaseRequest renewLeaseRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    int leaseSeconds = renewLeaseRequest.getLeaseSeconds();
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      TxnSnapshotRow snap = txnService.renewTransactionSnapshot(txnSnapshotId, leaseSeconds);
      return Response.ok(toSnapshot(txnService, snap)).build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (SQLException e) {
      return serverError("renewTransactionSnapshot failed", e);
    }
  }

  @Override
  public Response beginTransaction(
      String prefix,
      BeginTransactionRequest beginTransactionRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    TransactionIsolation isolation = beginTransactionRequest.getIsolation();
    int leaseSeconds = beginTransactionRequest.getLeaseSeconds();
    String principalName =
        securityContext.getUserPrincipal() != null
            ? securityContext.getUserPrincipal().getName()
            : "unknown";
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      TransactionRow txn =
          txnService.beginTransaction(isolation.name(), leaseSeconds, principalName);
      return Response.ok(toTransaction(txnService, txn, true)).build();
    } catch (SQLException e) {
      return serverError("beginTransaction failed", e);
    }
  }

  @Override
  public Response getTransaction(
      String prefix, Long txnId, RealmContext realmContext, SecurityContext securityContext) {
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      TransactionRow txn = txnService.getTransaction(txnId);
      return Response.ok(toTransaction(txnService, txn, false)).build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (SQLException e) {
      return serverError("getTransaction failed", e);
    }
  }

  @Override
  public Response commitPolarisTransaction(
      String xTxnToken,
      String prefix,
      Long txnId,
      Object body,
      RealmContext realmContext,
      SecurityContext securityContext) {
    if (xTxnToken == null || xTxnToken.isBlank()) {
      return Response.status(401)
          .entity(
              ErrorResponse.builder()
                  .responseCode(401)
                  .withType("Unauthorized")
                  .withMessage("X-Txn-Token header is required")
                  .build())
          .build();
    }
    PolarisPrincipal principal = validatePrincipal(securityContext);
    String catalogName = prefixParser.prefixToCatalogName(prefix);

    // Hoisted so the SerializationFailure (409) catch can abort the transaction.
    TransactionService txnService = openTxnService(securityContext, prefix);
    try {
      if (txnService.isCommitted(txnId, xTxnToken)) {
        // A repeated COMMIT (for example after a lost response): already done.
        return Response.noContent().build();
      }
      IcebergCatalogHandler handler = handlerFactory.createHandler(catalogName, principal);
      try {
        handler.listNamespaces(org.apache.iceberg.catalog.Namespace.of(), null, null);
        publishBranches(txnService, handler, catalogName, principal, txnId, xTxnToken);
      } finally {
        closeQuietly(handler);
      }

      Map<String, Set<String>> leftover = txnService.branchesForCleanup(txnId);
      txnService.finalizeCommit(txnId);
      dropBranchesQuietly(securityContext, prefix, leftover);
      return Response.noContent().build();
    } catch (TransactionService.SerializationFailureException e) {
      LOGGER.info("Serialization failure for txn={}: {}", txnId, e.getMessage());
      try {
        dropBranchesQuietly(securityContext, prefix, txnService.branchesForCleanup(txnId));
      } catch (SQLException cleanupEx) {
        LOGGER.warn("Failed to list branches of txn={} for cleanup", txnId, cleanupEx);
      }
      // The failure fired before finalizeCommit + finalizeEntitiesWithCommittedSnapshots, so no
      // entity writes were persisted. Abort the transaction (mark ABORTED) so it
      // does not linger IN_PROGRESS until the reaper. Wrap so an abort failure still returns 409.
      try {
        txnService.abortTransaction(txnId, xTxnToken);
      } catch (Exception abortEx) {
        LOGGER.warn("Failed to abort txn={} after serialization failure", txnId, abortEx);
      }
      return Response.status(409)
          .entity(
              ErrorResponse.builder()
                  .responseCode(409)
                  .withType("SerializationFailure")
                  .withMessage(e.getMessage())
                  .build())
          .build();
    } catch (jakarta.ws.rs.BadRequestException e) {
      return Response.status(400).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.ForbiddenException e) {
      return Response.status(403).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (SQLException e) {
      return serverError("commitTransaction failed", e);
    }
  }

  private static void closeQuietly(IcebergCatalogHandler handler) {
    try {
      handler.close();
    } catch (Exception ignored) {
    }
  }

  @Override
  public Response getSubtransaction(
      String xSubtxnToken,
      String prefix,
      Long subtxnId,
      RealmContext realmContext,
      SecurityContext securityContext) {
    if (xSubtxnToken == null || xSubtxnToken.isBlank()) {
      return Response.status(401).entity(simpleError("X-Subtxn-Token header is required")).build();
    }
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      // subtxnId + xSubtxnToken address the subtransaction directly. Return the full
      // subtransaction so a worker sees every table it owns and that table's base snapshot.
      TransactionService.SubtxnInfo info = txnService.getSubtransactionInfo(subtxnId, xSubtxnToken);
      return Response.ok(toSubtransaction(txnService, info, false)).build();
    } catch (jakarta.ws.rs.BadRequestException e) {
      return Response.status(400).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.ForbiddenException e) {
      return Response.status(403).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (java.sql.SQLException e) {
      return serverError("getSubtransaction failed", e);
    }
  }

  @Override
  public Response abortTransaction(
      String xTxnToken,
      String prefix,
      Long txnId,
      RealmContext realmContext,
      SecurityContext securityContext) {
    if (xTxnToken == null || xTxnToken.isBlank()) {
      return Response.status(401).entity(simpleError("X-Txn-Token header is required")).build();
    }
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      Map<String, Set<String>> toDrop = txnService.branchesForCleanup(txnId);
      txnService.abortTransaction(txnId, xTxnToken);
      dropBranchesQuietly(securityContext, prefix, toDrop);
      return Response.noContent().build();
    } catch (jakarta.ws.rs.ForbiddenException e) {
      return Response.status(403).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (SQLException e) {
      return serverError("abortTransaction failed", e);
    }
  }

  @Override
  public Response renewTransaction(
      String xTxnToken,
      String prefix,
      Long txnId,
      RenewLeaseRequest renewLeaseRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    int leaseSeconds = renewLeaseRequest.getLeaseSeconds();
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      TransactionRow txn = txnService.renewTransaction(txnId, xTxnToken, leaseSeconds);
      return Response.ok(toTransaction(txnService, txn, false)).build();
    } catch (jakarta.ws.rs.ForbiddenException e) {
      return Response.status(403).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (SQLException e) {
      return serverError("renewTransaction failed", e);
    }
  }

  @Override
  public Response createSubtransaction(
      String xTxnToken,
      String prefix,
      Long txnId,
      CreateSubtransactionRequest createSubtransactionRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    if (xTxnToken == null || xTxnToken.isBlank()) {
      return Response.status(401).entity(simpleError("X-Txn-Token header is required")).build();
    }
    PolarisPrincipal principal = validatePrincipal(securityContext);
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    IcebergCatalogHandler handler = handlerFactory.createHandler(catalogName, principal);
    try {
      handler.listNamespaces(Namespace.of(), null, null);
      TransactionService txnService = handler.newTransactionServiceForCatalog();

      // A subtransaction groups one or more tables. Accept either the multi-table `tables` list
      // (preferred) or the single-table `table_identifier` shorthand.
      List<String> tableIds = new java.util.ArrayList<>();
      if (createSubtransactionRequest.getTables() != null
          && !createSubtransactionRequest.getTables().isEmpty()) {
        for (var t : createSubtransactionRequest.getTables()) {
          tableIds.add(t.getTableIdentifier());
        }
      } else if (createSubtransactionRequest.getTableIdentifier() != null) {
        tableIds.add(createSubtransactionRequest.getTableIdentifier());
      } else {
        return Response.status(400)
            .entity(
                simpleError("createSubtransaction requires either 'tables' or 'table_identifier'"))
            .build();
      }

      // Fail fast: the coordinator's COMMIT will move these tables' refs, so check now that it
      // may, instead of failing at the final publish after the workers have run.
      for (String tableId : tableIds) {
        requireRefUpdatePrivilege(catalogName, principal, tableId);
      }

      // Record each table's base snapshot S0 at the transaction's read point (latest for
      // READ_COMMITTED); every attempt creates its branch there.
      String readPoint =
          txnService.encodeHandleForSnapshot(txnService.getTransaction(txnId).txnSnapshotId());
      List<TransactionService.SubtxnTableSpec> specs = new java.util.ArrayList<>();
      for (String tableId : tableIds) {
        specs.add(
            new TransactionService.SubtxnTableSpec(
                tableId,
                baseSnapshotId(catalogName, principal, tableId, readPoint),
                resolveTableEntityId(handlerFactory, catalogName, principal, tableId)));
      }
      TransactionService.SubtxnInfo subtxn =
          txnService.createSubtransaction(
              txnId,
              xTxnToken,
              createSubtransactionRequest.getName(),
              createSubtransactionRequest.getLeaseSeconds(),
              specs);
      return Response.ok(toSubtransaction(txnService, subtxn, true)).build();
    } catch (TransactionService.TableAlreadyOwnedException e) {
      return Response.status(409).entity(conflict(e.getMessage())).build();
    } catch (org.apache.iceberg.exceptions.ForbiddenException e) {
      return Response.status(403).entity(forbidden(e.getMessage())).build();
    } catch (jakarta.ws.rs.BadRequestException | jakarta.ws.rs.ForbiddenException e) {
      return Response.status(e instanceof jakarta.ws.rs.ForbiddenException ? 403 : 400)
          .entity(simpleError(e.getMessage()))
          .build();
    } catch (SQLException e) {
      return serverError("createSubtransaction failed", e);
    } finally {
      try {
        handler.close();
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
  }

  @Override
  public Response commitSubtransaction(
      String xSubtxnToken,
      String prefix,
      Long txnId,
      Long subtxnId,
      Integer xSubtxnAttempt,
      RealmContext realmContext,
      SecurityContext securityContext) {
    if (xSubtxnToken == null || xSubtxnToken.isBlank()) {
      return Response.status(401).entity(simpleError("X-Subtxn-Token header is required")).build();
    }
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      return commitSubtransactionAttempt(
          txnService, securityContext, prefix, txnId, subtxnId, xSubtxnToken, xSubtxnAttempt);
    } catch (jakarta.ws.rs.BadRequestException e) {
      return Response.status(400).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.ForbiddenException e) {
      return Response.status(403).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (SQLException e) {
      return serverError("commitSubtransaction failed", e);
    }
  }

  @Override
  public Response abortSubtransaction(
      String prefix,
      Long txnId,
      Long subtxnId,
      String xSubtxnToken,
      String xTxnToken,
      RealmContext realmContext,
      SecurityContext securityContext) {
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      // Abort = roll the subtransaction back permanently (not reopened for retry). The parent
      // transaction will skip this subtransaction's operations at commit.
      Map<String, Set<String>> toDrop = subtransactionBranches(txnService, txnId, subtxnId, null);
      txnService.rollbackSubtransaction(txnId, subtxnId, xSubtxnToken, xTxnToken, false);
      dropBranchesQuietly(securityContext, prefix, toDrop);
      return Response.noContent().build();
    } catch (jakarta.ws.rs.BadRequestException e) {
      return Response.status(400).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.ForbiddenException e) {
      return Response.status(403).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (SQLException e) {
      return serverError("abortSubtransaction failed", e);
    }
  }

  @Override
  public Response rollbackSubtransaction(
      String prefix,
      Long txnId,
      Long subtxnId,
      String xSubtxnToken,
      String xTxnToken,
      Integer xSubtxnAttempt,
      RollbackSubtransactionRequest rollbackSubtransactionRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    // reopen_for_retry defaults to true: roll the subtransaction back but keep it so another
    // attempt (possibly a different worker) can re-stage the same subtransaction id/name.
    boolean reopenForRetry = true;
    if (rollbackSubtransactionRequest != null
        && rollbackSubtransactionRequest.getReopenForRetry() != null) {
      reopenForRetry = rollbackSubtransactionRequest.getReopenForRetry();
    }
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      Map<String, Set<String>> toDrop =
          subtransactionBranches(txnService, txnId, subtxnId, xSubtxnAttempt);
      txnService.rollbackSubtransaction(txnId, subtxnId, xSubtxnToken, xTxnToken, reopenForRetry);
      dropBranchesQuietly(securityContext, prefix, toDrop);
      return Response.noContent().build();
    } catch (jakarta.ws.rs.BadRequestException e) {
      return Response.status(400).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.ForbiddenException e) {
      return Response.status(403).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (SQLException e) {
      return serverError("rollbackSubtransaction failed", e);
    }
  }

  @Override
  public Response startSubtransactionAttempt(
      String xSubtxnToken,
      String prefix,
      Long txnId,
      Long subtxnId,
      RealmContext realmContext,
      SecurityContext securityContext) {
    if (xSubtxnToken == null || xSubtxnToken.isBlank()) {
      return Response.status(401).entity(simpleError("X-Subtxn-Token header is required")).build();
    }
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      TransactionService.AttemptInfo attempt =
          txnService.startSubtransactionAttempt(txnId, subtxnId, xSubtxnToken);
      return Response.ok(
              new SubtransactionAttempt(attempt.subtxnId(), attempt.attempt(), attempt.branch()))
          .build();
    } catch (jakarta.ws.rs.BadRequestException e) {
      return Response.status(400).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.ForbiddenException e) {
      return Response.status(403).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (SQLException e) {
      return serverError("startSubtransactionAttempt failed", e);
    }
  }

  // ---------------------------------------------------------------------------
  // Attempt / publish helpers
  // ---------------------------------------------------------------------------

  /**
   * Commits one attempt: freezes each table's branch head (the attempt's branch must exist) and
   * stages the subtransaction if no other attempt won first. A losing attempt's branch is dropped.
   */
  private Response commitSubtransactionAttempt(
      TransactionService txnService,
      SecurityContext securityContext,
      String prefix,
      long txnId,
      long subtxnId,
      String subtxnToken,
      Integer attempt)
      throws SQLException {
    if (attempt == null) {
      return Response.status(400).entity(simpleError("X-Subtxn-Attempt is required")).build();
    }
    PolarisPrincipal principal = validatePrincipal(securityContext);
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    String branch = TransactionService.attemptBranchName(subtxnToken, attempt);
    List<JdbcTransactionPersistence.BranchHead> heads = new java.util.ArrayList<>();
    for (JdbcTransactionPersistence.BranchOp op :
        txnService.branchOpsForSubtransaction(txnId, subtxnId, subtxnToken)) {
      SnapshotRef ref = currentMetadata(catalogName, principal, op.tableUuid()).ref(branch);
      if (ref == null) {
        return Response.status(400)
            .entity(
                simpleError(
                    "Attempt "
                        + attempt
                        + " has no branch on "
                        + op.tableUuid()
                        + "; create it at the base snapshot before committing"))
            .build();
      }
      heads.add(new JdbcTransactionPersistence.BranchHead(op.opId(), branch, ref.snapshotId()));
    }
    if (!txnService.commitSubtransactionAttempt(txnId, subtxnId, subtxnToken, attempt, heads)) {
      dropBranchesQuietly(
          securityContext, prefix, subtransactionBranches(txnService, txnId, subtxnId, attempt));
      return Response.status(409)
          .entity(
              conflict(
                  "Subtransaction "
                      + subtxnId
                      + " was already committed by another attempt (or is no longer open);"
                      + " attempt "
                      + attempt
                      + " is discarded"))
          .build();
    }
    return Response.noContent().build();
  }

  /**
   * Publishes every subtransaction's winning attempt in ONE atomic multi-table commit: per table,
   * assert the branch is still at the frozen head, move main to it and drop the branch ({@link
   * BranchPublish}). If main moved and the attempt only appended, the appends are rebased onto it,
   * retried if main moves again; any other change on a moved table is a serialization failure.
   */
  private void publishBranches(
      TransactionService txnService,
      IcebergCatalogHandler handler,
      String catalogName,
      PolarisPrincipal principal,
      long txnId,
      String txnToken)
      throws SQLException {
    TransactionService.BranchPublishPlan plan = txnService.prepareBranchPublish(txnId, txnToken);
    if (plan.winners().isEmpty()) {
      return;
    }
    try {
      for (int attempt = 1; ; attempt++) {
        // Building fails at once if a change cannot be rebased; only the commit race is retried.
        List<UpdateTableRequest> changes = publishChanges(plan, catalogName, principal);
        try {
          // The commit logs each table, its branch and what it does to main.
          handler.commitTransaction(
              new org.apache.iceberg.rest.requests.CommitTransactionRequest(changes));
          return;
        } catch (CommitFailedException e) {
          if (attempt >= MAX_PUBLISH_ATTEMPTS) {
            throw e;
          }
          LOGGER.info(
              "Publishing txn={} raced another commit (attempt {}/{}), rebuilding: {}",
              txnId,
              attempt,
              MAX_PUBLISH_ATTEMPTS,
              e.getMessage());
        }
      }
    } catch (CommitFailedException e) {
      throw new TransactionService.SerializationFailureException(
          "could not serialize access: a table changed since the transaction's snapshot ("
              + e.getMessage()
              + ")");
    }
  }

  private List<UpdateTableRequest> publishChanges(
      TransactionService.BranchPublishPlan plan, String catalogName, PolarisPrincipal principal) {
    List<UpdateTableRequest> changes = new java.util.ArrayList<>();
    for (JdbcTransactionPersistence.BranchOp op : plan.winners()) {
      TableIdentifier tableId = parseTableId(op.tableUuid());
      IcebergCatalogHandler tableHandler = handlerFactory.createHandler(catalogName, principal);
      try {
        BranchPublish.TableChange change =
            BranchPublish.forTable(
                tableHandler.loadTableForPublish(tableId),
                op.branchName(),
                op.branchHeadSnapshotId(),
                op.baseSnapshotId());
        changes.add(UpdateTableRequest.create(tableId, change.requirements(), change.updates()));
      } finally {
        closeQuietly(tableHandler);
      }
    }
    return changes;
  }

  /** The table's base snapshot (null: no snapshot) at {@code readPoint}, or latest if null. */
  private Long baseSnapshotId(
      String catalogName, PolarisPrincipal principal, String tableIdentifier, String readPoint) {
    IcebergCatalogHandler tableHandler = handlerFactory.createHandler(catalogName, principal);
    try {
      TableIdentifier tableId = parseTableId(tableIdentifier);
      TableMetadata metadata =
          tableHandler.loadTable(tableId, Optional.ofNullable(readPoint)).tableMetadata();
      Snapshot current = metadata.currentSnapshot();
      return current != null ? current.snapshotId() : null;
    } finally {
      closeQuietly(tableHandler);
    }
  }

  private TableMetadata currentMetadata(
      String catalogName, PolarisPrincipal principal, String tableIdentifier) {
    IcebergCatalogHandler tableHandler = handlerFactory.createHandler(catalogName, principal);
    try {
      return tableHandler
          .loadTable(parseTableId(tableIdentifier), Optional.empty())
          .tableMetadata();
    } finally {
      closeQuietly(tableHandler);
    }
  }

  /** The attempt branches of a subtransaction per table: one attempt, or all if null. */
  private static Map<String, Set<String>> subtransactionBranches(
      TransactionService txnService, long txnId, long subtxnId, Integer attempt)
      throws SQLException {
    Map<String, Set<String>> byTable = new java.util.LinkedHashMap<>();
    for (JdbcTransactionPersistence.BranchOp op :
        txnService.branchOpsForSubtransaction(txnId, subtxnId)) {
      Set<String> branches =
          byTable.computeIfAbsent(op.tableUuid(), k -> new java.util.HashSet<>());
      int from = attempt != null ? attempt : 2;
      int to = attempt != null ? attempt : op.subtxnAttempt();
      for (int a = from; a <= to; a++) {
        branches.add(TransactionService.attemptBranchName(op.subtxnToken(), a));
      }
    }
    return byTable;
  }

  /**
   * Best-effort removal of attempt branches. Cleanup only: a leftover branch is never published and
   * expires with the table's ref retention.
   */
  private void dropBranchesQuietly(
      SecurityContext securityContext, String prefix, Map<String, Set<String>> branchesByTable) {
    if (branchesByTable.isEmpty()) {
      return;
    }
    PolarisPrincipal principal = validatePrincipal(securityContext);
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    for (Map.Entry<String, Set<String>> entry : branchesByTable.entrySet()) {
      try {
        TableMetadata metadata = currentMetadata(catalogName, principal, entry.getKey());
        List<MetadataUpdate> removals = new java.util.ArrayList<>();
        for (String branch : entry.getValue()) {
          if (metadata.ref(branch) != null) {
            removals.add(new MetadataUpdate.RemoveSnapshotRef(branch));
          }
        }
        if (removals.isEmpty()) {
          continue;
        }
        IcebergCatalogHandler tableHandler = handlerFactory.createHandler(catalogName, principal);
        try {
          tableHandler.updateTable(
              parseTableId(entry.getKey()),
              UpdateTableRequest.create(parseTableId(entry.getKey()), List.of(), removals));
        } finally {
          closeQuietly(tableHandler);
        }
      } catch (RuntimeException e) {
        LOGGER.warn("Failed to drop attempt branches on {}: {}", entry.getKey(), e.getMessage());
      }
    }
  }

  private static TableIdentifier parseTableId(String tableIdentifier) {
    String[] parts = tableIdentifier.split("\\.");
    if (parts.length < 2) {
      throw new jakarta.ws.rs.BadRequestException(
          "Invalid table_identifier '" + tableIdentifier + "': expected 'namespace.table'");
    }
    return TableIdentifier.of(
        Namespace.of(Arrays.copyOf(parts, parts.length - 1)), parts[parts.length - 1]);
  }

  private void requireRefUpdatePrivilege(
      String catalogName, PolarisPrincipal principal, String tableIdentifier) {
    IcebergCatalogHandler tableHandler = handlerFactory.createHandler(catalogName, principal);
    try {
      tableHandler.authorizeRefUpdates(parseTableId(tableIdentifier));
    } finally {
      closeQuietly(tableHandler);
    }
  }

  private static ErrorResponse forbidden(String message) {
    return ErrorResponse.builder()
        .responseCode(403)
        .withType("Forbidden")
        .withMessage(message)
        .build();
  }

  private static ErrorResponse conflict(String message) {
    return ErrorResponse.builder()
        .responseCode(409)
        .withType("Conflict")
        .withMessage(message)
        .build();
  }

  @Override
  public Response renewSubtransaction(
      String xSubtxnToken,
      String prefix,
      Long txnId,
      Long subtxnId,
      RenewLeaseRequest renewLeaseRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    try {
      TransactionService txnService = openTxnService(securityContext, prefix);
      TransactionService.SubtxnInfo subtxn =
          txnService.renewSubtransaction(
              txnId, subtxnId, xSubtxnToken, renewLeaseRequest.getLeaseSeconds());
      return Response.ok(toSubtransaction(txnService, subtxn, false)).build();
    } catch (jakarta.ws.rs.BadRequestException e) {
      return Response.status(400).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.ForbiddenException e) {
      return Response.status(403).entity(simpleError(e.getMessage())).build();
    } catch (jakarta.ws.rs.NotFoundException e) {
      return notFound(e.getMessage());
    } catch (SQLException e) {
      return serverError("renewSubtransaction failed", e);
    }
  }

  /**
   * Builds a {@link TransactionSnapshot} from a write-linked {@code txn_snapshots} row (the by-id
   * GET/renew endpoints). The uniform read wire is the string {@code txn_snapshot} handle, derived
   * here from the row's read point; standalone read snapshots carry no row and are minted directly.
   */
  private static TransactionSnapshot toSnapshot(
      TransactionService txnService, TxnSnapshotRow snap) {
    return new TransactionSnapshot(
        txnService.encodeHandleForSnapshot(snap), Date.from(snap.expiresAt()));
  }

  private static Transaction toTransaction(
      TransactionService txnService, TransactionRow txn, boolean includeToken) throws SQLException {
    return new Transaction(
        txn.txnId(),
        includeToken ? txn.txnToken() : null,
        toTransactionStatus(txn.status()),
        parseIsolation(txn.isolation()),
        txn.txnSnapshotId(),
        txnService.encodeHandleForSnapshot(txn.txnSnapshotId()),
        Date.from(txn.expiresAt()),
        Date.from(txn.startedAt()),
        txn.endedAt() != null ? Date.from(txn.endedAt()) : null);
  }

  private static TransactionIsolation parseIsolation(String raw) {
    if (raw == null || raw.isBlank()) {
      return TransactionIsolation.REPEATABLE_READ;
    }
    try {
      return TransactionIsolation.valueOf(raw.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      return TransactionIsolation.REPEATABLE_READ;
    }
  }

  /**
   * Builds a {@link Subtransaction} response from a {@link TransactionService.SubtxnInfo}. The
   * {@code subtxn_id}/{@code subtxn_token} address the subtransaction directly; the {@code
   * operations} list carries each table, its base snapshot and, once committed, the winning
   * attempt's branch.
   */
  private static Subtransaction toSubtransaction(
      TransactionService txnService, TransactionService.SubtxnInfo info, boolean includeToken)
      throws SQLException {
    JdbcTransactionPersistence.SubtxnRow subtxn = info.subtxn();
    List<SubtransactionOperation> ops = new java.util.ArrayList<>(info.operations().size());
    for (OperationRow op : info.operations()) {
      ops.add(
          new SubtransactionOperation(
              op.opId(),
              op.tableUuid(),
              op.baseSnapshotId(),
              toSubtransactionStatus(op.status()),
              op.branchName()));
    }
    return new Subtransaction(
        subtxn.subtxnId(),
        includeToken ? subtxn.subtxnToken() : null,
        subtxn.txnId(),
        info.parentTxnSnapshotId(),
        txnService.encodeHandleForSnapshot(info.parentTxnSnapshotId()),
        subtxn.name(),
        subtxn.attempt(),
        ops,
        subtxnStatusToSubtransactionStatus(subtxn.status()),
        Date.from(subtxn.expiresAt()));
  }

  private static TransactionStatus toTransactionStatus(int status) {
    return switch (status) {
      case JdbcTransactionPersistence.TXN_STATUS_COMMITTED -> TransactionStatus.COMMITTED;
      case JdbcTransactionPersistence.TXN_STATUS_ABORTED -> TransactionStatus.ABORTED;
      default -> TransactionStatus.IN_PROGRESS;
    };
  }

  private static SubtransactionStatus toSubtransactionStatus(int status) {
    return switch (status) {
      case JdbcTransactionPersistence.OP_STATUS_COMMITTED -> SubtransactionStatus.COMMITTED;
      case JdbcTransactionPersistence.OP_STATUS_ABORTED -> SubtransactionStatus.ABORTED;
      default -> SubtransactionStatus.IN_PROGRESS;
    };
  }

  /**
   * Maps a subtransaction status to the wire {@link SubtransactionStatus}. A STAGED subtransaction
   * (all ops staged, awaiting parent commit) surfaces as COMMITTED to the client; an OPEN one as
   * IN_PROGRESS.
   */
  private static SubtransactionStatus subtxnStatusToSubtransactionStatus(int subtxnStatus) {
    return switch (subtxnStatus) {
      case JdbcTransactionPersistence.SUBTXN_STATUS_STAGED -> SubtransactionStatus.COMMITTED;
      case JdbcTransactionPersistence.SUBTXN_STATUS_ABORTED -> SubtransactionStatus.ABORTED;
      default -> SubtransactionStatus.IN_PROGRESS;
    };
  }

  private static ErrorResponse simpleError(String message) {
    return ErrorResponse.builder()
        .responseCode(400)
        .withType("BadRequest")
        .withMessage(message)
        .build();
  }

  private static Response notFound(String message) {
    return Response.status(404)
        .entity(
            ErrorResponse.builder()
                .responseCode(404)
                .withType("NotFound")
                .withMessage(message)
                .build())
        .build();
  }

  private static Response serverError(String message, SQLException e) {
    LOGGER.error(message, e);
    return Response.serverError()
        .entity(
            ErrorResponse.builder()
                .responseCode(500)
                .withType("InternalServerError")
                .withMessage(message + ": " + e.getMessage())
                .build())
        .build();
  }
}
