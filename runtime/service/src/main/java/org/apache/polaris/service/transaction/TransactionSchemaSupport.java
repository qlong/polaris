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

import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.persistence.BasePersistence;
import org.apache.polaris.persistence.relational.jdbc.DatabaseType;
import org.apache.polaris.persistence.relational.jdbc.JdbcBasePersistenceImpl;

/**
 * Single decision point for "can this deployment run multi-table transactions?".
 *
 * <p>The answer is <b>not</b> "is a JDBC datasource configured?". The transaction tables ({@code
 * transactions}, {@code subtransactions}, {@code committed_table_snapshots}, {@code
 * commit_scn_counter}, ...) are in the PostgreSQL and H2 schema scripts from schema version 7; the
 * CockroachDB script doesn't have them. A deployment can therefore be fully JDBC-backed and still
 * have none of those tables.
 *
 * <p>Gating on the datasource instead of the database makes every table commit attempt an INSERT
 * into a non-existent relation, which fails the commit outright. Gating here keeps such deployments
 * on the pre-existing non-transactional path.
 */
public final class TransactionSchemaSupport {

  private TransactionSchemaSupport() {}

  /**
   * Whether the metastore behind {@code callContext} is JDBC-backed <i>and</i> its database has the
   * transaction tables.
   */
  public static boolean isSupported(CallContext callContext) {
    if (callContext == null) {
      return false;
    }
    return isSupported(callContext.getPolarisCallContext().getMetaStore());
  }

  /** Whether {@code metaStore} is JDBC-backed and its database has the transaction tables. */
  public static boolean isSupported(BasePersistence metaStore) {
    return metaStore instanceof JdbcBasePersistenceImpl jdbc && jdbc.supportsTransactions();
  }

  /**
   * Dialect-level variant for callers that run outside a request and therefore have no {@link
   * CallContext} or metastore to consult -- notably the background transaction reaper.
   */
  public static boolean isSupported(DatabaseType databaseType) {
    return databaseType != null && databaseType != DatabaseType.COCKROACHDB;
  }
}
