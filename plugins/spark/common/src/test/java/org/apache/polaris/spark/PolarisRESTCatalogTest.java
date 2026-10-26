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
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.auth.AuthProperties;
import org.apache.iceberg.rest.auth.AuthSession;
import org.apache.iceberg.rest.auth.OAuth2Properties;
import org.apache.iceberg.rest.auth.OAuth2Util;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.polaris.spark.rest.GenericTableEndpoints;
import org.apache.polaris.spark.rest.GenericTable;
import org.apache.polaris.spark.rest.ListGenericTablesRESTResponse;
import org.apache.polaris.spark.rest.LoadGenericTableRESTResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

public class PolarisRESTCatalogTest {

  private RESTClient mockClient;
  private PolarisRESTCatalog catalog;

  @BeforeEach
  public void setup() {
    mockClient = mock(RESTClient.class);
    when(mockClient.withAuthSession(any())).thenReturn(mockClient);

    catalog = new PolarisRESTCatalog(config -> mockClient);
  }

  @Test
  public void testInitializeWithDefaultEndpoints() {
    ConfigResponse configResponse =
        ConfigResponse.builder()
            .withDefaults(ImmutableMap.of())
            .withOverrides(ImmutableMap.of())
            .build();

    when(mockClient.get(any(), anyMap(), eq(ConfigResponse.class), anyMap(), any()))
        .thenReturn(configResponse);

    Map<String, String> properties =
        ImmutableMap.of(CatalogProperties.URI, "http://localhost:8181");

    catalog.initialize("test", properties);

    verify(mockClient).get(any(), anyMap(), eq(ConfigResponse.class), anyMap(), any());
  }

  @Test
  public void testInitializeWithCustomEndpoints() {
    ConfigResponse configResponse =
        ConfigResponse.builder()
            .withDefaults(ImmutableMap.of())
            .withOverrides(ImmutableMap.of())
            .withEndpoints(
                ImmutableList.of(
                    GenericTableEndpoints.V1_LIST_GENERIC_TABLES,
                    GenericTableEndpoints.V1_CREATE_GENERIC_TABLE))
            .build();

    when(mockClient.get(any(), anyMap(), eq(ConfigResponse.class), anyMap(), any()))
        .thenReturn(configResponse);

    Map<String, String> properties =
        ImmutableMap.of(CatalogProperties.URI, "http://localhost:8181");

    catalog.initialize("test", properties);

    verify(mockClient).get(any(), anyMap(), eq(ConfigResponse.class), anyMap(), any());
  }

  @Test
  public void testInitializeWithPageSize() {
    ConfigResponse configResponse =
        ConfigResponse.builder()
            .withDefaults(ImmutableMap.of())
            .withOverrides(ImmutableMap.of())
            .build();

    when(mockClient.get(any(), anyMap(), eq(ConfigResponse.class), anyMap(), any()))
        .thenReturn(configResponse);

    Map<String, String> properties =
        ImmutableMap.of(
            CatalogProperties.URI,
            "http://localhost:8181",
            PolarisRESTCatalog.REST_PAGE_SIZE,
            "10");

    catalog.initialize("test", properties);

    verify(mockClient).get(any(), anyMap(), eq(ConfigResponse.class), anyMap(), any());
  }

  @Test
  public void testInitializeWithInvalidPageSize() throws IOException {
    ConfigResponse configResponse =
        ConfigResponse.builder()
            .withDefaults(ImmutableMap.of())
            .withOverrides(ImmutableMap.of())
            .build();

    when(mockClient.get(any(), anyMap(), eq(ConfigResponse.class), anyMap(), any()))
        .thenReturn(configResponse);

    Map<String, String> properties =
        ImmutableMap.of(
            CatalogProperties.URI,
            "http://localhost:8181",
            PolarisRESTCatalog.REST_PAGE_SIZE,
            "-1");

    assertThatThrownBy(() -> catalog.initialize("test", properties))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("must be a positive integer");

    // once by the init client's try-with-resources, once by the cleanup of the catalog client
    verify(mockClient, times(2)).close();
  }

  @Test
  public void testInitializeWithoutCredentialsUsesNoAuth() {
    initializeCatalog();
    catalog.dropGenericTable(TableIdentifier.of("test_ns", "test_table"));

    ArgumentCaptor<AuthSession> sessions = ArgumentCaptor.forClass(AuthSession.class);
    verify(mockClient, atLeastOnce()).withAuthSession(sessions.capture());
    assertThat(sessions.getAllValues()).containsOnly(AuthSession.EMPTY);
  }

  @Test
  public void testInitializeWithTokenUsesOAuth2Session() {
    when(mockClient.get(any(), anyMap(), eq(ConfigResponse.class), anyMap(), any()))
        .thenReturn(
            ConfigResponse.builder()
                .withDefaults(ImmutableMap.of())
                .withOverrides(ImmutableMap.of())
                .build());

    catalog.initialize(
        "test",
        ImmutableMap.of(
            CatalogProperties.URI,
            "http://localhost:8181",
            AuthProperties.AUTH_TYPE,
            AuthProperties.AUTH_TYPE_OAUTH2,
            OAuth2Properties.TOKEN,
            "token"));
    catalog.dropGenericTable(TableIdentifier.of("test_ns", "test_table"));

    ArgumentCaptor<AuthSession> sessions = ArgumentCaptor.forClass(AuthSession.class);
    verify(mockClient, atLeastOnce()).withAuthSession(sessions.capture());
    assertThat(sessions.getValue())
        .isInstanceOfSatisfying(
            OAuth2Util.AuthSession.class,
            session ->
                assertThat(session.headers()).containsEntry("Authorization", "Bearer token"));
  }

  @Test
  public void testInitializeWithNullConfig() {
    assertThatThrownBy(() -> catalog.initialize("test", null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid configuration: null");
  }

  @Test
  public void testDefaultClientSendsConfigHeaders() throws Exception {
    AtomicReference<String> realm = new AtomicReference<>();
    AtomicReference<String> delegation = new AtomicReference<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/v1/config",
        exchange -> {
          realm.set(exchange.getRequestHeaders().getFirst("Polaris-Realm"));
          delegation.set(exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation"));
          byte[] body = "{\"defaults\":{},\"overrides\":{}}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    try {
      String uri = "http://127.0.0.1:" + server.getAddress().getPort();
      try (PolarisRESTCatalog restCatalog = new PolarisRESTCatalog()) {
        restCatalog.initialize(
            "test",
            ImmutableMap.of(
                CatalogProperties.URI,
                uri,
                "header.Polaris-Realm",
                "my-realm",
                "header.X-Iceberg-Access-Delegation",
                "vended-credentials"));
      }
      assertThat(realm.get()).isEqualTo("my-realm");
      assertThat(delegation.get()).isEqualTo("vended-credentials");
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void testListGenericTables() {
    initializeCatalog();

    Namespace namespace = Namespace.of("test_ns");
    TableIdentifier table1 = TableIdentifier.of(namespace, "table1");
    TableIdentifier table2 = TableIdentifier.of(namespace, "table2");

    ListGenericTablesRESTResponse response =
        new ListGenericTablesRESTResponse(null, ImmutableSet.of(table1, table2));

    when(mockClient.get(any(), anyMap(), eq(ListGenericTablesRESTResponse.class), anyMap(), any()))
        .thenReturn(response);

    List<TableIdentifier> tables = catalog.listGenericTables(namespace);

    assertThat(tables).hasSize(2);
    assertThat(tables).contains(table1, table2);
  }

  @Test
  public void testListGenericTablesWithPagination() {
    ConfigResponse configResponse =
        ConfigResponse.builder()
            .withDefaults(ImmutableMap.of())
            .withOverrides(ImmutableMap.of())
            .build();

    when(mockClient.get(any(), anyMap(), eq(ConfigResponse.class), anyMap(), any()))
        .thenReturn(configResponse);

    Map<String, String> properties =
        ImmutableMap.of(
            CatalogProperties.URI, "http://localhost:8181", PolarisRESTCatalog.REST_PAGE_SIZE, "2");

    catalog.initialize("test", properties);

    Namespace namespace = Namespace.of("test_ns");
    TableIdentifier table1 = TableIdentifier.of(namespace, "table1");
    TableIdentifier table2 = TableIdentifier.of(namespace, "table2");
    TableIdentifier table3 = TableIdentifier.of(namespace, "table3");

    ListGenericTablesRESTResponse response1 =
        new ListGenericTablesRESTResponse("page2", ImmutableSet.of(table1, table2));
    ListGenericTablesRESTResponse response2 =
        new ListGenericTablesRESTResponse(null, ImmutableSet.of(table3));

    when(mockClient.get(any(), anyMap(), eq(ListGenericTablesRESTResponse.class), anyMap(), any()))
        .thenReturn(response1, response2);

    List<TableIdentifier> tables = catalog.listGenericTables(namespace);

    assertThat(tables).hasSize(3);
    assertThat(tables).contains(table1, table2, table3);
  }

  @Test
  public void testCreateGenericTable() {
    initializeCatalog();

    TableIdentifier identifier = TableIdentifier.of("test_ns", "test_table");
    GenericTable table =
        GenericTable.builder()
            .name("test_table")
            .format("delta")
            .baseLocation("s3://bucket/path")
            .doc("Test table")
            .properties(ImmutableMap.of("key", "value"))
            .build();

    LoadGenericTableRESTResponse response = new LoadGenericTableRESTResponse(table);

    when(mockClient.post(any(), any(), eq(LoadGenericTableRESTResponse.class), anyMap(), any()))
        .thenReturn(response);

    GenericTable result =
        catalog.createGenericTable(
            identifier, "delta", "s3://bucket/path", "Test table", ImmutableMap.of("key", "value"));

    assertThat(result.name()).isEqualTo("test_table");
    assertThat(result.format()).isEqualTo("delta");
    assertThat(result.baseLocation()).isEqualTo("s3://bucket/path");
  }

  @Test
  public void testLoadGenericTable() {
    initializeCatalog();

    TableIdentifier identifier = TableIdentifier.of("test_ns", "test_table");
    GenericTable table = GenericTable.builder().name("test_table").format("delta").build();

    LoadGenericTableRESTResponse response = new LoadGenericTableRESTResponse(table);

    when(mockClient.get(any(), any(), eq(LoadGenericTableRESTResponse.class), anyMap(), any()))
        .thenReturn(response);

    GenericTable result = catalog.loadGenericTable(identifier);

    assertThat(result.name()).isEqualTo("test_table");
    assertThat(result.format()).isEqualTo("delta");
  }

  @Test
  public void testDropGenericTableSuccess() {
    initializeCatalog();

    TableIdentifier identifier = TableIdentifier.of("test_ns", "test_table");

    when(mockClient.delete(any(), any(), anyMap(), any())).thenReturn(null);

    boolean result = catalog.dropGenericTable(identifier);

    assertThat(result).isTrue();
  }

  @Test
  public void testDropGenericTableNotFound() {
    initializeCatalog();

    TableIdentifier identifier = TableIdentifier.of("test_ns", "test_table");

    when(mockClient.delete(any(), any(), anyMap(), any()))
        .thenThrow(new NoSuchTableException("Table not found"));

    boolean result = catalog.dropGenericTable(identifier);

    assertThat(result).isFalse();
  }

  @Test
  public void testFetchConfigWithWarehouseLocation() {
    RESTClient client = mock(RESTClient.class);
    Map<String, String> properties =
        ImmutableMap.of(
            CatalogProperties.URI,
            "http://localhost:8181",
            CatalogProperties.WAREHOUSE_LOCATION,
            "s3://warehouse");

    ConfigResponse expectedResponse =
        ConfigResponse.builder()
            .withDefaults(ImmutableMap.of())
            .withOverrides(ImmutableMap.of())
            .build();

    when(client.get(any(), anyMap(), eq(ConfigResponse.class), anyMap(), any()))
        .thenReturn(expectedResponse);

    ConfigResponse response = PolarisRESTCatalog.fetchConfig(client, properties);

    assertThat(response).isNotNull();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> queryParamsCaptor = ArgumentCaptor.forClass(Map.class);
    verify(client)
        .get(any(), queryParamsCaptor.capture(), eq(ConfigResponse.class), anyMap(), any());

    Map<String, String> capturedParams = queryParamsCaptor.getValue();
    assertThat(capturedParams)
        .containsEntry(CatalogProperties.WAREHOUSE_LOCATION, "s3://warehouse");
  }

  // -------------------------------------------------------------------------
  // Transaction REST method tests
  // -------------------------------------------------------------------------

  @Test
  public void testBeginTransactionCallsCorrectEndpoint() {
    initializeCatalog();

    org.apache.polaris.spark.rest.TransactionRESTResponse mockTxnResp =
        mock(org.apache.polaris.spark.rest.TransactionRESTResponse.class);
    when(mockTxnResp.txnId()).thenReturn(42L);
    when(mockTxnResp.txnToken()).thenReturn("tok");
    when(mockTxnResp.txnSnapshotId()).thenReturn(7L);

    when(mockClient.post(
            any(),
            any(),
            eq(org.apache.polaris.spark.rest.TransactionRESTResponse.class),
            anyMap(),
            any()))
        .thenReturn(mockTxnResp);

    org.apache.polaris.spark.rest.TransactionRESTResponse resp =
        catalog.beginTransaction("REPEATABLE_READ", 3600);

    assertThat(resp.txnId()).isEqualTo(42L);
    assertThat(resp.txnToken()).isEqualTo("tok");
    assertThat(resp.txnSnapshotId()).isEqualTo(7L);

    @SuppressWarnings("unchecked")
    ArgumentCaptor<String> pathCaptor = ArgumentCaptor.forClass(String.class);
    verify(mockClient)
        .post(
            pathCaptor.capture(),
            any(),
            eq(org.apache.polaris.spark.rest.TransactionRESTResponse.class),
            anyMap(),
            any());
    assertThat(pathCaptor.getValue()).endsWith("/transactions");
  }

  @Test
  public void testCommitTransactionPassesTxnTokenHeader() {
    initializeCatalog();

    when(mockClient.post(any(), any(), any(), anyMap(), any())).thenReturn(null);

    catalog.commitTransaction(42L, "secret-token");

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> headersCaptor = ArgumentCaptor.forClass(Map.class);
    verify(mockClient).post(any(), any(), any(), headersCaptor.capture(), any());
    assertThat(headersCaptor.getValue()).containsEntry("X-Txn-Token", "secret-token");
  }

  @Test
  public void testAbortTransactionPassesTxnTokenHeader() {
    initializeCatalog();

    when(mockClient.post(any(), any(), any(), anyMap(), any())).thenReturn(null);

    catalog.abortTransaction(99L, "abort-token");

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> headersCaptor = ArgumentCaptor.forClass(Map.class);
    verify(mockClient).post(any(), any(), any(), headersCaptor.capture(), any());
    assertThat(headersCaptor.getValue()).containsEntry("X-Txn-Token", "abort-token");
  }

  @Test
  public void testResolveTableMetadataLocationCallsCorrectEndpointWithSnapshotId() {
    initializeCatalog();

    org.apache.iceberg.rest.responses.LoadTableResponse mockLoadResp =
        mock(org.apache.iceberg.rest.responses.LoadTableResponse.class);
    when(mockLoadResp.metadataLocation()).thenReturn("file:///tmp/v5.metadata.json");

    when(mockClient.get(
            any(),
            anyMap(),
            eq(org.apache.iceberg.rest.responses.LoadTableResponse.class),
            anyMap(),
            any()))
        .thenReturn(mockLoadResp);

    TableIdentifier ident =
        TableIdentifier.of(org.apache.iceberg.catalog.Namespace.of("ns"), "orders");
    String location = catalog.resolveTableMetadataLocation(ident, "handle-47");

    assertThat(location).isEqualTo("file:///tmp/v5.metadata.json");

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> queryCaptor = ArgumentCaptor.forClass(Map.class);
    verify(mockClient)
        .get(
            any(),
            queryCaptor.capture(),
            eq(org.apache.iceberg.rest.responses.LoadTableResponse.class),
            anyMap(),
            any());
    // The read-point rides the wire as the opaque handle string under the txn_snapshot key.
    assertThat(queryCaptor.getValue()).containsEntry("txn_snapshot", "handle-47");
  }

  private void initializeCatalog() {
    ConfigResponse configResponse =
        ConfigResponse.builder()
            .withDefaults(ImmutableMap.of())
            .withOverrides(ImmutableMap.of())
            .withEndpoints(
                ImmutableList.of(
                    GenericTableEndpoints.V1_LIST_GENERIC_TABLES,
                    GenericTableEndpoints.V1_CREATE_GENERIC_TABLE,
                    GenericTableEndpoints.V1_LOAD_GENERIC_TABLE,
                    GenericTableEndpoints.V1_DELETE_GENERIC_TABLE))
            .build();

    when(mockClient.get(any(), anyMap(), eq(ConfigResponse.class), anyMap(), any()))
        .thenReturn(configResponse);

    Map<String, String> properties =
        ImmutableMap.of(CatalogProperties.URI, "http://localhost:8181");

    catalog.initialize("test", properties);
  }
}
