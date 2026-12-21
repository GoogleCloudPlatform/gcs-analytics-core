/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.gcs.analyticscore.client.auth;

import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mockito.Answers.CALLS_REAL_METHODS;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.withSettings;

import com.google.auth.http.HttpTransportFactory;
import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

/** Tests which token requests of {@link GcsCredentialsFactory} go through the configured proxy. */
class GcsCredentialsFactoryProxyTest {

  private static final String METADATA_TOKEN_PATH =
      "/computeMetadata/v1/instance/service-accounts/default/token";
  private static final URI TOKEN_SERVER_URI = URI.create("http://token-server.test/token");

  @TempDir Path tempDir;

  private RecordingTokenServer metadataServer;
  private RecordingTokenServer proxyServer;

  @BeforeEach
  void startServers() throws IOException {
    metadataServer = new RecordingTokenServer();
    proxyServer = new RecordingTokenServer();
  }

  @AfterEach
  void stopServers() {
    proxyServer.close();
    metadataServer.close();
  }

  @Test
  void createCredentials_computeEngineWithProxy_requestsMetadataTokenWithoutProxy()
      throws IOException {
    GcsAuthOptions options =
        GcsAuthOptions.builder()
            .setAuthType(AuthType.COMPUTE_ENGINE)
            .setProxyAddress(proxyServer.address())
            .build();

    createAndRefreshCredentials(options);

    assertThat(proxyServer.requestUris()).isEmpty();
  }

  @Test
  void createCredentials_computeEngineWithProxy_requestsTokenFromMetadataServer()
      throws IOException {
    GcsAuthOptions options =
        GcsAuthOptions.builder()
            .setAuthType(AuthType.COMPUTE_ENGINE)
            .setProxyAddress(proxyServer.address())
            .build();

    createAndRefreshCredentials(options);

    assertThat(metadataServer.requestUris()).hasSize(1);
  }

  @Test
  void
      createCredentials_applicationDefaultOnComputeEngineWithProxy_requestsMetadataTokenWithoutProxy()
          throws IOException {
    GcsAuthOptions options =
        GcsAuthOptions.builder()
            .setAuthType(AuthType.APPLICATION_DEFAULT)
            .setProxyAddress(proxyServer.address())
            .build();

    try (MockedStatic<GoogleCredentials> mockedGoogleCredentials =
        mockStatic(GoogleCredentials.class, withSettings().defaultAnswer(CALLS_REAL_METHODS))) {
      // Application Default Credentials resolve to this on Compute Engine.
      mockedGoogleCredentials
          .when(() -> GoogleCredentials.getApplicationDefault(any(HttpTransportFactory.class)))
          .thenAnswer(
              invocation ->
                  ComputeEngineCredentials.newBuilder()
                      .setHttpTransportFactory(invocation.getArgument(0))
                      .build());

      createAndRefreshCredentials(options);
    }

    assertThat(proxyServer.requestUris()).isEmpty();
  }

  @Test
  void createCredentials_serviceAccountKeyfileWithProxy_requestsTokenThroughProxy()
      throws GeneralSecurityException, IOException {
    GcsAuthOptions options =
        GcsAuthOptions.builder()
            .setAuthType(AuthType.SERVICE_ACCOUNT_JSON_KEYFILE)
            .setServiceAccountJsonKeyfile(TestServiceAccountKeyFile.writeTo(tempDir).toString())
            .setTokenServerUri(TOKEN_SERVER_URI)
            .setProxyAddress(proxyServer.address())
            .build();

    createAndRefreshCredentials(options);

    assertThat(proxyServer.requestUris()).containsExactly(TOKEN_SERVER_URI.toString());
  }

  /**
   * Creates credentials from {@code options} and refreshes them once, while the auth library uses
   * {@link #metadataServer} as the Compute Engine metadata server.
   */
  private void createAndRefreshCredentials(GcsAuthOptions options) throws IOException {
    String metadataServerUrl = "http://" + metadataServer.address();
    // Has the effect of the GCE_METADATA_HOST environment variable, which a test cannot set: the
    // auth library derives both URLs from it.
    try (MockedStatic<ComputeEngineCredentials> mockedComputeEngineCredentials =
        mockStatic(
            ComputeEngineCredentials.class, withSettings().defaultAnswer(CALLS_REAL_METHODS))) {
      mockedComputeEngineCredentials
          .when(() -> ComputeEngineCredentials.getMetadataServerUrl())
          .thenReturn(metadataServerUrl);
      mockedComputeEngineCredentials
          .when(() -> ComputeEngineCredentials.getTokenServerEncodedUrl())
          .thenReturn(metadataServerUrl + METADATA_TOKEN_PATH);

      ((GoogleCredentials) GcsCredentialsFactory.createCredentials(options)).refresh();
    }
  }

  /** Local HTTP server that records the URI of every request and answers with an access token. */
  private static final class RecordingTokenServer implements AutoCloseable {

    private static final byte[] TOKEN_RESPONSE =
        "{\"access_token\":\"fake-access-token\",\"expires_in\":3600,\"token_type\":\"Bearer\"}"
            .getBytes(UTF_8);

    private final HttpServer server;
    private final List<String> requestUris = new CopyOnWriteArrayList<>();

    RecordingTokenServer() throws IOException {
      server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
      server.createContext("/", this::handle);
      server.start();
    }

    String address() {
      return server.getAddress().getAddress().getHostAddress()
          + ":"
          + server.getAddress().getPort();
    }

    List<String> requestUris() {
      return requestUris;
    }

    @Override
    public void close() {
      server.stop(0);
    }

    private void handle(HttpExchange exchange) throws IOException {
      requestUris.add(exchange.getRequestURI().toString());
      exchange.getRequestBody().readAllBytes();
      exchange.getResponseHeaders().set("Content-Type", "application/json");
      exchange.sendResponseHeaders(200, TOKEN_RESPONSE.length);
      try (OutputStream responseBody = exchange.getResponseBody()) {
        responseBody.write(TOKEN_RESPONSE);
      }
    }
  }
}
