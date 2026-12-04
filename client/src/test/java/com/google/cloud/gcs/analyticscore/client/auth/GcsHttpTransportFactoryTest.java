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
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;

import com.google.api.client.googleapis.GoogleUtils;
import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.http.HttpResponse;
import com.google.api.client.http.HttpResponseException;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.ConnectionFactory;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.cloud.gcs.analyticscore.client.auth.GcsHttpTransportFactory.KeepAliveSslSocketFactory;
import com.google.cloud.gcs.analyticscore.common.RedactedString;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Authenticator;
import java.net.Authenticator.RequestorType;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.PasswordAuthentication;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.URI;
import java.net.URL;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLSocketFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.MockedStatic;

class GcsHttpTransportFactoryTest {

  private static final String TUNNELING_DISABLED_SCHEMES_PROPERTY =
      "jdk.http.auth.tunneling.disabledSchemes";
  private static final String SHOULD_USE_PROXY_PROPERTY = "com.google.api.client.should_use_proxy";
  private static final String HTTPS_PROXY_HOST_PROPERTY = "https.proxyHost";
  private static final String HTTPS_PROXY_PORT_PROPERTY = "https.proxyPort";
  private static final String PROXY_HOST = "proxy.example.com";
  private static final int PROXY_PORT = 8080;
  private static final String PROXY_ADDRESS = PROXY_HOST + ":" + PROXY_PORT;
  private static final Duration READ_TIMEOUT = Duration.ofSeconds(5);

  @Nullable private Authenticator originalAuthenticator;
  @Nullable private String originalTunnelingDisabledSchemes;
  @Nullable private String originalShouldUseProxy;
  @Nullable private String originalHttpsProxyHost;
  @Nullable private String originalHttpsProxyPort;

  @BeforeEach
  void captureGlobalState() {
    originalAuthenticator = Authenticator.getDefault();
    originalTunnelingDisabledSchemes = System.getProperty(TUNNELING_DISABLED_SCHEMES_PROPERTY);
    originalShouldUseProxy = System.getProperty(SHOULD_USE_PROXY_PROPERTY);
    originalHttpsProxyHost = System.getProperty(HTTPS_PROXY_HOST_PROPERTY);
    originalHttpsProxyPort = System.getProperty(HTTPS_PROXY_PORT_PROPERTY);
  }

  @AfterEach
  void restoreGlobalState() {
    Authenticator.setDefault(originalAuthenticator);
    restoreSystemProperty(TUNNELING_DISABLED_SCHEMES_PROPERTY, originalTunnelingDisabledSchemes);
    restoreSystemProperty(SHOULD_USE_PROXY_PROPERTY, originalShouldUseProxy);
    restoreSystemProperty(HTTPS_PROXY_HOST_PROPERTY, originalHttpsProxyHost);
    restoreSystemProperty(HTTPS_PROXY_PORT_PROPERTY, originalHttpsProxyPort);
  }

  @Test
  void createProxy_nullUri_returnsNull() {
    Proxy proxy = GcsHttpTransportFactory.createProxy(null);

    assertThat(proxy).isNull();
  }

  @Test
  void createProxy_proxyUri_returnsHttpProxy() {
    Proxy proxy = GcsHttpTransportFactory.createProxy(URI.create("//127.0.0.1:3128"));

    assertThat(proxy.type()).isEqualTo(Proxy.Type.HTTP);
  }

  @Test
  void createProxy_proxyUri_returnsProxyWithConfiguredAddress() {
    Proxy proxy = GcsHttpTransportFactory.createProxy(URI.create("//127.0.0.1:3128"));

    assertThat(proxy.address()).isEqualTo(new InetSocketAddress("127.0.0.1", 3128));
  }

  @Test
  void createNetHttpTransportBuilder_installsKeepAliveSslSocketFactory()
      throws IOException, GeneralSecurityException {
    NetHttpTransport.Builder builder =
        GcsHttpTransportFactory.createNetHttpTransportBuilder(
            null, READ_TIMEOUT, TrustStoreSource.GOOGLE_BUNDLED);

    assertThat(builder.getSslSocketFactory()).isInstanceOf(KeepAliveSslSocketFactory.class);
  }

  @Test
  void createNetHttpTransportBuilder_googleBundledTrustStore_doesNotUseSystemDefaultSocketFactory()
      throws IOException, GeneralSecurityException {
    NetHttpTransport.Builder builder =
        GcsHttpTransportFactory.createNetHttpTransportBuilder(
            null, READ_TIMEOUT, TrustStoreSource.GOOGLE_BUNDLED);

    // Google's bundled trust store yields a dedicated SSLSocketFactory, not the JVM default.
    assertThat(
            ((KeepAliveSslSocketFactory) builder.getSslSocketFactory()).getWrappedSocketFactory())
        .isNotSameInstanceAs(HttpsURLConnection.getDefaultSSLSocketFactory());
  }

  @Test
  void createNetHttpTransportBuilder_systemDefaultTrustStore_usesSystemDefaultSocketFactory()
      throws IOException, GeneralSecurityException {
    NetHttpTransport.Builder builder =
        GcsHttpTransportFactory.createNetHttpTransportBuilder(
            null, READ_TIMEOUT, TrustStoreSource.SYSTEM_DEFAULT);

    // Custom endpoints, such as Trusted Partner Cloud, validate against the JVM's trust store.
    assertThat(
            ((KeepAliveSslSocketFactory) builder.getSslSocketFactory()).getWrappedSocketFactory())
        .isSameInstanceAs(HttpsURLConnection.getDefaultSSLSocketFactory());
  }

  @Test
  void createNetHttpTransportBuilder_fromGcsAuthOptionsWithProxy_appliesConfiguredReadTimeout()
      throws IOException, GeneralSecurityException {
    GcsAuthOptions options =
        GcsAuthOptions.builder()
            .setProxyAddress(PROXY_ADDRESS)
            .setHttpReadTimeout(Duration.ofSeconds(10))
            .build();

    NetHttpTransport.Builder builder =
        GcsHttpTransportFactory.createNetHttpTransportBuilder(
            options, TrustStoreSource.GOOGLE_BUNDLED);

    assertThat(((KeepAliveSslSocketFactory) builder.getSslSocketFactory()).getReadTimeoutMillis())
        .isEqualTo(10_000);
  }

  @Test
  void createNetHttpTransportBuilder_fromGcsAuthOptionsWithoutProxy_appliesDefaultReadTimeout()
      throws IOException, GeneralSecurityException {
    GcsAuthOptions options = GcsAuthOptions.builder().build();

    NetHttpTransport.Builder builder =
        GcsHttpTransportFactory.createNetHttpTransportBuilder(
            options, TrustStoreSource.GOOGLE_BUNDLED);

    assertThat(((KeepAliveSslSocketFactory) builder.getSslSocketFactory()).getReadTimeoutMillis())
        .isEqualTo(5_000);
  }

  @Test
  void createHttpTransport_withProxyAddress_returnsNetHttpTransport() throws IOException {
    GcsAuthOptions options = GcsAuthOptions.builder().setProxyAddress(PROXY_ADDRESS).build();

    HttpTransport transport =
        GcsHttpTransportFactory.createHttpTransport(options, TrustStoreSource.GOOGLE_BUNDLED);

    assertThat(transport).isInstanceOf(NetHttpTransport.class);
  }

  @Test
  void createHttpTransport_nullOptions_throwsNullPointerException() {
    assertThrows(
        NullPointerException.class,
        () -> GcsHttpTransportFactory.createHttpTransport(null, TrustStoreSource.GOOGLE_BUNDLED));
  }

  @Test
  void createHttpTransport_nullTrustStoreSource_throwsNullPointerException() {
    assertThrows(
        NullPointerException.class,
        () -> GcsHttpTransportFactory.createHttpTransport(GcsAuthOptions.builder().build(), null));
  }

  @Test
  void createHttpTransport_trustStoreFailure_throwsIOExceptionWithCause() {
    GeneralSecurityException trustStoreFailure =
        new GeneralSecurityException("Simulated trust store load failure");

    try (MockedStatic<GoogleUtils> mockedGoogleUtils = mockStatic(GoogleUtils.class)) {
      mockedGoogleUtils.when(GoogleUtils::getCertificateTrustStore).thenThrow(trustStoreFailure);

      IOException thrown =
          assertThrows(
              IOException.class,
              () ->
                  GcsHttpTransportFactory.createHttpTransport(
                      GcsAuthOptions.builder().build(), TrustStoreSource.GOOGLE_BUNDLED));

      assertThat(thrown).hasCauseThat().isSameInstanceAs(trustStoreFailure);
    }
  }

  @Test
  void createNetHttpTransportBuilder_nullReadTimeout_throwsNullPointerException() {
    assertThrows(
        NullPointerException.class,
        () ->
            GcsHttpTransportFactory.createNetHttpTransportBuilder(
                null, null, TrustStoreSource.GOOGLE_BUNDLED));
  }

  @Test
  void createNetHttpTransportBuilder_zeroReadTimeout_appliesNoSocketTimeout()
      throws IOException, GeneralSecurityException {
    NetHttpTransport.Builder builder =
        GcsHttpTransportFactory.createNetHttpTransportBuilder(
            null, Duration.ZERO, TrustStoreSource.GOOGLE_BUNDLED);

    assertThat(((KeepAliveSslSocketFactory) builder.getSslSocketFactory()).getReadTimeoutMillis())
        .isEqualTo(0);
  }

  @Test
  void createNetHttpTransportBuilder_negativeReadTimeout_throwsIllegalArgumentException() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GcsHttpTransportFactory.createNetHttpTransportBuilder(
                null, Duration.ofMillis(-1), TrustStoreSource.GOOGLE_BUNDLED));
  }

  @Test
  void createNetHttpTransportBuilder_subMillisecondReadTimeout_throwsIllegalArgumentException() {
    // Rounding this down to zero would silently leave reads unbounded.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GcsHttpTransportFactory.createNetHttpTransportBuilder(
                null, Duration.ofNanos(500), TrustStoreSource.GOOGLE_BUNDLED));
  }

  @Test
  void createNetHttpTransportBuilder_readTimeout_appliesTimeoutToSocketFactory()
      throws IOException, GeneralSecurityException {
    NetHttpTransport.Builder builder =
        GcsHttpTransportFactory.createNetHttpTransportBuilder(
            null, Duration.ofSeconds(7), TrustStoreSource.GOOGLE_BUNDLED);

    assertThat(((KeepAliveSslSocketFactory) builder.getSslSocketFactory()).getReadTimeoutMillis())
        .isEqualTo(7000);
  }

  @Test
  void createNetHttpTransportBuilder_readTimeoutOverflowingInt_throwsIllegalArgumentException() {
    Duration readTimeout = Duration.ofMillis(Integer.MAX_VALUE + 1L);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            GcsHttpTransportFactory.createNetHttpTransportBuilder(
                null, readTimeout, TrustStoreSource.GOOGLE_BUNDLED));
  }

  @Test
  void toTimeoutMillis_maxHttpTimeout_returnsMaxIntValue() {
    int timeoutMillis =
        GcsHttpTransportFactory.toTimeoutMillis(GcsAuthOptions.MAX_HTTP_TIMEOUT, "connectTimeout");

    assertThat(timeoutMillis).isEqualTo(Integer.MAX_VALUE);
  }

  @Test
  void toTimeoutMillis_exceedingMaxHttpTimeoutByNanos_throwsIllegalArgumentException() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GcsHttpTransportFactory.toTimeoutMillis(
                GcsAuthOptions.MAX_HTTP_TIMEOUT.plusNanos(1), "connectTimeout"));
  }

  @Test
  void toTimeoutMillis_durationMax_throwsIllegalArgumentException() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GcsHttpTransportFactory.toTimeoutMillis(
                Duration.ofSeconds(Long.MAX_VALUE), "connectTimeout"));
  }

  @Test
  void keepAliveSslSocketFactory_negativeTimeout_throwsIllegalArgumentException() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new KeepAliveSslSocketFactory(new FakeSslSocketFactory(), -1));
  }

  @ParameterizedTest(name = "createSocket overload: {0}")
  @MethodSource("createSocketOverloads")
  void customSslSocketFactory_anyCreateSocketOverload_enablesKeepAlive(
      String overload, CreateSocket createSocket) throws IOException {
    KeepAliveSslSocketFactory socketFactory =
        new KeepAliveSslSocketFactory(new FakeSslSocketFactory(), 1234);

    try (Socket socket = createSocket.apply(socketFactory)) {
      assertThat(socket.getKeepAlive()).isTrue();
    }
  }

  @ParameterizedTest(name = "createSocket overload: {0}")
  @MethodSource("createSocketOverloads")
  void customSslSocketFactory_anyCreateSocketOverload_appliesReadTimeout(
      String overload, CreateSocket createSocket) throws IOException {
    KeepAliveSslSocketFactory socketFactory =
        new KeepAliveSslSocketFactory(new FakeSslSocketFactory(), 1234);

    try (Socket socket = createSocket.apply(socketFactory)) {
      assertThat(socket.getSoTimeout()).isEqualTo(1234);
    }
  }

  /**
   * Supplies every {@code createSocket} overload of {@link SSLSocketFactory}, so that socket
   * customization cannot silently regress on an overload that no caller happens to exercise today.
   */
  private static Stream<Arguments> createSocketOverloads() throws IOException {
    InetAddress address = InetAddress.getByName("10.0.0.1");
    return Stream.of(
        Arguments.of("()", (CreateSocket) SSLSocketFactory::createSocket),
        Arguments.of(
            "(String, int)",
            (CreateSocket) factory -> factory.createSocket("host.example.com", 443)),
        Arguments.of(
            "(String, int, InetAddress, int)",
            (CreateSocket) factory -> factory.createSocket("host.example.com", 443, address, 0)),
        Arguments.of(
            "(InetAddress, int)", (CreateSocket) factory -> factory.createSocket(address, 443)),
        Arguments.of(
            "(InetAddress, int, InetAddress, int)",
            (CreateSocket) factory -> factory.createSocket(address, 443, address, 0)),
        Arguments.of(
            "(Socket, String, int, boolean)",
            (CreateSocket)
                factory -> factory.createSocket(new Socket(), "host.example.com", 443, false)),
        Arguments.of(
            "(Socket, InputStream, boolean)",
            (CreateSocket)
                factory ->
                    factory.createSocket(
                        new Socket(), new ByteArrayInputStream(new byte[0]), false)));
  }

  /** Invokes one of the {@code createSocket} overloads of an {@link SSLSocketFactory}. */
  @FunctionalInterface
  private interface CreateSocket {

    Socket apply(SSLSocketFactory socketFactory) throws IOException;
  }

  @Test
  void customSslSocketFactory_nullSocketFromWrappedFactory_returnsNull() throws IOException {
    FakeSslSocketFactory wrapped =
        new FakeSslSocketFactory() {
          @Override
          public Socket createSocket() {
            return null;
          }
        };
    KeepAliveSslSocketFactory socketFactory = new KeepAliveSslSocketFactory(wrapped, 1234);

    assertThat(socketFactory.createSocket()).isNull();
  }

  @Test
  void customSslSocketFactory_customizationFails_propagatesFailure() {
    KeepAliveSslSocketFactory socketFactory =
        new KeepAliveSslSocketFactory(new FailingSslSocketFactory(), 1234);

    assertThrows(SocketException.class, socketFactory::createSocket);
  }

  @Test
  void customSslSocketFactory_customizationFails_closesCreatedSocket() {
    FailingSslSocketFactory wrapped = new FailingSslSocketFactory();
    KeepAliveSslSocketFactory socketFactory = new KeepAliveSslSocketFactory(wrapped, 1234);

    assertThrows(SocketException.class, socketFactory::createSocket);

    assertThat(wrapped.lastCreatedSocket.isClosed()).isTrue();
  }

  @Test
  void
      customSslSocketFactory_wrappingSocketWithAutoCloseFalseAndCustomizationFails_keepsSocketOpen()
          throws IOException {
    KeepAliveSslSocketFactory socketFactory =
        new KeepAliveSslSocketFactory(new FakeSslSocketFactory(), 1234);
    try (Socket callerOwnedSocket =
        new Socket() {
          @Override
          public synchronized void setSoTimeout(int timeout) throws SocketException {
            throw new SocketException("Socket is no longer usable");
          }
        }) {
      assertThrows(
          SocketException.class,
          () ->
              socketFactory.createSocket(
                  callerOwnedSocket, "host.example.com", 443, /* autoClose= */ false));

      assertThat(callerOwnedSocket.isClosed()).isFalse();
    }
  }

  @Test
  void customSslSocketFactory_wrappingSocketWithAutoCloseTrueAndCustomizationFails_closesSocket()
      throws IOException {
    KeepAliveSslSocketFactory socketFactory =
        new KeepAliveSslSocketFactory(new FakeSslSocketFactory(), 1234);
    try (Socket wrappedSocket =
        new Socket() {
          @Override
          public synchronized void setSoTimeout(int timeout) throws SocketException {
            throw new SocketException("Socket is no longer usable");
          }
        }) {
      assertThrows(
          SocketException.class,
          () ->
              socketFactory.createSocket(
                  wrappedSocket, "host.example.com", 443, /* autoClose= */ true));

      assertThat(wrappedSocket.isClosed()).isTrue();
    }
  }

  @Test
  void customSslSocketFactory_customizationAndCloseBothFail_addsCloseFailureAsSuppressed() {
    IOException closeFailure = new IOException("Failed to close socket");
    FakeSslSocketFactory wrapped =
        new FakeSslSocketFactory() {
          @Override
          public Socket createSocket() {
            return new Socket() {
              @Override
              public synchronized void setSoTimeout(int timeout) throws SocketException {
                throw new SocketException("Socket is no longer usable");
              }

              @Override
              public synchronized void close() throws IOException {
                throw closeFailure;
              }
            };
          }
        };
    KeepAliveSslSocketFactory socketFactory = new KeepAliveSslSocketFactory(wrapped, 1234);

    SocketException thrown = assertThrows(SocketException.class, socketFactory::createSocket);

    assertThat(thrown.getSuppressed()).asList().containsExactly(closeFailure);
  }

  @Test
  void customSslSocketFactory_getDefaultCipherSuites_delegatesToWrappedFactory() {
    FakeSslSocketFactory wrapped = new FakeSslSocketFactory();
    KeepAliveSslSocketFactory socketFactory = new KeepAliveSslSocketFactory(wrapped, 1234);

    assertThat(socketFactory.getDefaultCipherSuites()).isEqualTo(wrapped.getDefaultCipherSuites());
  }

  @Test
  void customSslSocketFactory_getSupportedCipherSuites_delegatesToWrappedFactory() {
    FakeSslSocketFactory wrapped = new FakeSslSocketFactory();
    KeepAliveSslSocketFactory socketFactory = new KeepAliveSslSocketFactory(wrapped, 1234);

    assertThat(socketFactory.getSupportedCipherSuites())
        .isEqualTo(wrapped.getSupportedCipherSuites());
  }

  /**
   * An {@link SSLSocketFactory} that hands out unconnected plain sockets, so that socket
   * customization can be asserted without opening a TLS connection.
   */
  private static class FakeSslSocketFactory extends SSLSocketFactory {

    private static final String[] DEFAULT_CIPHER_SUITES = {"FAKE_DEFAULT_CIPHER_SUITE"};
    private static final String[] SUPPORTED_CIPHER_SUITES = {"FAKE_SUPPORTED_CIPHER_SUITE"};

    @Override
    public String[] getDefaultCipherSuites() {
      return DEFAULT_CIPHER_SUITES.clone();
    }

    @Override
    public String[] getSupportedCipherSuites() {
      return SUPPORTED_CIPHER_SUITES.clone();
    }

    @Override
    public Socket createSocket() {
      return new Socket();
    }

    @Override
    public Socket createSocket(Socket s, InputStream consumed, boolean autoClose) {
      return s;
    }

    @Override
    public Socket createSocket(Socket s, String host, int port, boolean autoClose) {
      return s;
    }

    @Override
    public Socket createSocket(String host, int port) {
      return new Socket();
    }

    @Override
    public Socket createSocket(InetAddress address, int port) {
      return new Socket();
    }

    @Override
    public Socket createSocket(String host, int port, InetAddress clientAddress, int clientPort) {
      return new Socket();
    }

    @Override
    public Socket createSocket(
        InetAddress address, int port, InetAddress clientAddress, int clientPort) {
      return new Socket();
    }
  }

  /**
   * An {@link SSLSocketFactory} whose sockets reject customization, standing in for a socket that
   * dies between creation and configuration.
   */
  private static final class FailingSslSocketFactory extends FakeSslSocketFactory {

    private Socket lastCreatedSocket;

    @Override
    public Socket createSocket() {
      lastCreatedSocket =
          new Socket() {
            @Override
            public synchronized void setSoTimeout(int timeout) throws SocketException {
              throw new SocketException("Socket is no longer usable");
            }
          };
      return lastCreatedSocket;
    }
  }

  @Test
  void createProxyAuthenticator_matchingProxy_servesUsername() {
    Authenticator authenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy(PROXY_HOST), new PasswordAuthentication("user", "pass".toCharArray()));

    PasswordAuthentication credentials =
        requestProxyCredentials(authenticator, PROXY_HOST, PROXY_PORT, RequestorType.PROXY);

    assertThat(credentials.getUserName()).isEqualTo("user");
  }

  @Test
  void createProxyAuthenticator_matchingProxy_servesPassword() {
    Authenticator authenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy(PROXY_HOST), new PasswordAuthentication("user", "pass".toCharArray()));

    PasswordAuthentication credentials =
        requestProxyCredentials(authenticator, PROXY_HOST, PROXY_PORT, RequestorType.PROXY);

    assertThat(credentials.getPassword()).isEqualTo("pass".toCharArray());
  }

  @Test
  void createProxyAuthenticator_caseInsensitiveHost_servesCredentials() {
    Authenticator authenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy(PROXY_HOST), new PasswordAuthentication("user", "pass".toCharArray()));

    PasswordAuthentication credentials =
        requestProxyCredentials(
            authenticator, PROXY_HOST.toUpperCase(Locale.ROOT), PROXY_PORT, RequestorType.PROXY);

    assertThat(credentials.getUserName()).isEqualTo("user");
  }

  @Test
  void createProxyAuthenticator_ipv6Host_servesCredentials() {
    Proxy ipv6Proxy = GcsHttpTransportFactory.createProxy(URI.create("http://[::1]:" + PROXY_PORT));
    Authenticator authenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(
            ipv6Proxy, new PasswordAuthentication("user", "pass".toCharArray()));

    PasswordAuthentication unbracketedCompressed =
        requestProxyCredentials(authenticator, "::1", PROXY_PORT, RequestorType.PROXY);
    PasswordAuthentication bracketedCompressed =
        requestProxyCredentials(authenticator, "[::1]", PROXY_PORT, RequestorType.PROXY);
    PasswordAuthentication expanded =
        requestProxyCredentials(authenticator, "0:0:0:0:0:0:0:1", PROXY_PORT, RequestorType.PROXY);

    assertThat(unbracketedCompressed.getUserName()).isEqualTo("user");
    assertThat(bracketedCompressed.getUserName()).isEqualTo("user");
    assertThat(expanded.getUserName()).isEqualTo("user");
  }

  @Test
  void createProxyAuthenticator_unresolvableScopedIpv6RequestingHost_returnsNull() {
    Authenticator hostnameProxyAuthenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy(PROXY_HOST), new PasswordAuthentication("user", "pass".toCharArray()));
    Authenticator ipProxyAuthenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy("fe80::1"), new PasswordAuthentication("user", "pass".toCharArray()));

    assertThat(
            requestProxyCredentials(
                hostnameProxyAuthenticator,
                "fe80::1%nonexistent0",
                PROXY_PORT,
                RequestorType.PROXY))
        .isNull();
    assertThat(
            requestProxyCredentials(
                ipProxyAuthenticator, "fe80::1%nonexistent0", PROXY_PORT, RequestorType.PROXY))
        .isNull();
  }

  @Test
  void createProxyAuthenticator_differentIpv6ScopeId_returnsNull() {
    Authenticator authenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy("fe80::1%1"), new PasswordAuthentication("user", "pass".toCharArray()));

    PasswordAuthentication matchingScope =
        requestProxyCredentials(authenticator, "fe80::1%1", PROXY_PORT, RequestorType.PROXY);
    PasswordAuthentication differentScope =
        requestProxyCredentials(authenticator, "fe80::1%2", PROXY_PORT, RequestorType.PROXY);

    assertThat(matchingScope.getUserName()).isEqualTo("user");
    assertThat(differentScope).isNull();
  }

  @Test
  void createProxyAuthenticator_differentHost_returnsNull() {
    Authenticator authenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy(PROXY_HOST), new PasswordAuthentication("user", "pass".toCharArray()));

    PasswordAuthentication credentials =
        requestProxyCredentials(
            authenticator, "other.example.com", PROXY_PORT, RequestorType.PROXY);

    assertThat(credentials).isNull();
  }

  @Test
  void createProxyAuthenticator_differentPort_returnsNull() {
    Authenticator authenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy(PROXY_HOST), new PasswordAuthentication("user", "pass".toCharArray()));

    PasswordAuthentication credentials =
        requestProxyCredentials(authenticator, PROXY_HOST, PROXY_PORT + 1, RequestorType.PROXY);

    assertThat(credentials).isNull();
  }

  @Test
  void createProxyAuthenticator_serverRequestor_returnsNull() {
    Authenticator authenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy(PROXY_HOST), new PasswordAuthentication("user", "pass".toCharArray()));

    PasswordAuthentication credentials =
        requestProxyCredentials(authenticator, PROXY_HOST, PROXY_PORT, RequestorType.SERVER);

    assertThat(credentials).isNull();
  }

  @Test
  void createProxyAuthenticator_nullRequestingHost_returnsNull() {
    Authenticator authenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy(PROXY_HOST), new PasswordAuthentication("user", "pass".toCharArray()));

    PasswordAuthentication credentials =
        requestProxyCredentials(authenticator, /* host= */ null, PROXY_PORT, RequestorType.PROXY);

    assertThat(credentials).isNull();
  }

  @Test
  void createProxyAuthenticator_nonHttpProxy_throwsIllegalArgumentException() {
    Proxy socksProxy =
        new Proxy(Proxy.Type.SOCKS, InetSocketAddress.createUnresolved(PROXY_HOST, PROXY_PORT));
    PasswordAuthentication auth = new PasswordAuthentication("user", "pass".toCharArray());

    assertThrows(
        IllegalArgumentException.class,
        () -> GcsHttpTransportFactory.createProxyAuthenticator(socksProxy, auth));
    assertThrows(
        IllegalArgumentException.class,
        () -> GcsHttpTransportFactory.createProxyAuthenticator(Proxy.NO_PROXY, auth));
  }

  @Test
  void createProxyAuthenticator_sameCredentials_reusesAuthenticatorInstance() {
    Proxy proxy1 = createHttpProxy("reuse.example.com");
    Proxy proxy2 = createHttpProxy("REUSE.EXAMPLE.COM");

    Authenticator first =
        GcsHttpTransportFactory.createProxyAuthenticator(
            proxy1, new PasswordAuthentication("same-user", "same-pass".toCharArray()));
    Authenticator second =
        GcsHttpTransportFactory.createProxyAuthenticator(
            proxy2, new PasswordAuthentication("same-user", "same-pass".toCharArray()));

    assertThat(second).isSameInstanceAs(first);
  }

  @Test
  void createProxyAuthenticator_differentCredentialsOrProxy_returnsDistinctInstances() {
    Proxy baseProxy = createHttpProxy("distinct.example.com");
    Proxy otherHostProxy = createHttpProxy("other-distinct.example.com");
    Proxy otherPortProxy =
        new Proxy(
            Proxy.Type.HTTP, InetSocketAddress.createUnresolved("distinct.example.com", 9090));

    Authenticator base =
        GcsHttpTransportFactory.createProxyAuthenticator(
            baseProxy, new PasswordAuthentication("user1", "pass1".toCharArray()));
    Authenticator differentUser =
        GcsHttpTransportFactory.createProxyAuthenticator(
            baseProxy, new PasswordAuthentication("user2", "pass1".toCharArray()));
    Authenticator differentPassword =
        GcsHttpTransportFactory.createProxyAuthenticator(
            baseProxy, new PasswordAuthentication("user1", "pass2".toCharArray()));
    Authenticator differentHost =
        GcsHttpTransportFactory.createProxyAuthenticator(
            otherHostProxy, new PasswordAuthentication("user1", "pass1".toCharArray()));
    Authenticator differentPort =
        GcsHttpTransportFactory.createProxyAuthenticator(
            otherPortProxy, new PasswordAuthentication("user1", "pass1".toCharArray()));

    assertThat(differentUser).isNotSameInstanceAs(base);
    assertThat(differentPassword).isNotSameInstanceAs(base);
    assertThat(differentHost).isNotSameInstanceAs(base);
    assertThat(differentPort).isNotSameInstanceAs(base);
  }

  @Test
  void createProxyAuthenticator_exceedingCacheCapacity_evictsLeastRecentlyUsedEntry() {
    PasswordAuthentication auth = new PasswordAuthentication("lru-user", "lru-pass".toCharArray());
    Authenticator first =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy("lru-0.example.com"), auth);
    Authenticator second =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy("lru-1.example.com"), auth);
    for (int i = 2; i < 64; i++) {
      GcsHttpTransportFactory.createProxyAuthenticator(
          createHttpProxy("lru-" + i + ".example.com"), auth);
    }

    // Touch lru-0 so it becomes most recently used, then insert one more entry to evict lru-1.
    Authenticator firstHit =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy("lru-0.example.com"), auth);
    GcsHttpTransportFactory.createProxyAuthenticator(createHttpProxy("lru-64.example.com"), auth);

    Authenticator firstAfterEviction =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy("lru-0.example.com"), auth);
    Authenticator secondAfterEviction =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy("lru-1.example.com"), auth);
    assertThat(firstHit).isSameInstanceAs(first);
    assertThat(firstAfterEviction).isSameInstanceAs(first);
    assertThat(secondAfterEviction).isNotSameInstanceAs(second);
  }

  @Test
  void createProxyConnectionFactory_unsupportedSetAuthenticator_throwsIOExceptionWithoutFallback()
      throws IOException {
    Authenticator sentinelAuthenticator = new Authenticator() {};
    Authenticator.setDefault(sentinelAuthenticator);
    Authenticator proxyAuthenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(
            createHttpProxy(PROXY_HOST), new PasswordAuthentication("user", "pass".toCharArray()));
    HttpURLConnection unsupportedConnection = mock(HttpURLConnection.class);
    doThrow(new UnsupportedOperationException("not supported"))
        .when(unsupportedConnection)
        .setAuthenticator(proxyAuthenticator);
    ConnectionFactory connectionFactory =
        GcsHttpTransportFactory.createProxyConnectionFactory(
            url -> unsupportedConnection, proxyAuthenticator);

    IOException thrown =
        assertThrows(
            IOException.class,
            () -> connectionFactory.openConnection(new URL("https://storage.googleapis.com")));

    assertThat(thrown).hasMessageThat().contains("Per-connection proxy authentication");
    assertThat(thrown).hasCauseThat().isInstanceOf(UnsupportedOperationException.class);
    verify(unsupportedConnection).disconnect();
    assertThat(Authenticator.getDefault()).isSameInstanceAs(sentinelAuthenticator);
  }

  @Test
  void createNetHttpTransportBuilder_withShouldUseProxyPropertyAndCredentials_buildsTransport()
      throws IOException, GeneralSecurityException {
    System.setProperty(SHOULD_USE_PROXY_PROPERTY, "true");
    System.setProperty(HTTPS_PROXY_HOST_PROPERTY, "127.0.0.1");
    System.setProperty(HTTPS_PROXY_PORT_PROPERTY, String.valueOf(PROXY_PORT));
    GcsAuthOptions options =
        GcsAuthOptions.builder()
            .setProxyAddress("127.0.0.1:" + PROXY_PORT)
            .setProxyUsername(RedactedString.create("user"))
            .setProxyPassword(RedactedString.create("pass"))
            .build();

    NetHttpTransport.Builder builder =
        GcsHttpTransportFactory.createNetHttpTransportBuilder(
            options, TrustStoreSource.GOOGLE_BUNDLED);

    assertThat(builder.build()).isNotNull();
  }

  @Test
  void createHttpTransport_perTransportProxyCredentials_isolatesCredentialsAcrossTransports()
      throws IOException {
    Authenticator sentinelAuthenticator = new Authenticator() {};
    Authenticator.setDefault(sentinelAuthenticator);

    try (RecordingProxyServer proxyServer = new RecordingProxyServer()) {
      String proxyAddress = "127.0.0.1:" + proxyServer.getPort();
      GcsAuthOptions unauthOptionsWithProxy1 =
          GcsAuthOptions.builder()
              .setAuthType(AuthType.UNAUTHENTICATED)
              .setProxyAddress(proxyAddress)
              .setProxyUsername(RedactedString.create("user1"))
              .setProxyPassword(RedactedString.create("pass1"))
              .build();
      GcsAuthOptions optionsWithProxyNoAuth =
          GcsAuthOptions.builder()
              .setAuthType(AuthType.UNAUTHENTICATED)
              .setProxyAddress(proxyAddress)
              .build();
      GcsAuthOptions optionsWithProxy2 =
          GcsAuthOptions.builder()
              .setAuthType(AuthType.UNAUTHENTICATED)
              .setProxyAddress(proxyAddress)
              .setProxyUsername(RedactedString.create("user2"))
              .setProxyPassword(RedactedString.create("pass2"))
              .build();

      GcsCredentialsFactory.createCredentials(unauthOptionsWithProxy1);

      HttpTransport transport1 =
          GcsHttpTransportFactory.createHttpTransport(
              unauthOptionsWithProxy1, TrustStoreSource.SYSTEM_DEFAULT);
      HttpTransport transport2 =
          GcsHttpTransportFactory.createHttpTransport(
              optionsWithProxyNoAuth, TrustStoreSource.SYSTEM_DEFAULT);
      HttpTransport transport3 =
          GcsHttpTransportFactory.createHttpTransport(
              optionsWithProxy2, TrustStoreSource.SYSTEM_DEFAULT);
      try {
        String expectedAuth1 = basicAuthHeader("user1", "pass1");
        String expectedAuth2 = basicAuthHeader("user2", "pass2");

        executeProxyGet(transport1, "http://example.com/t1-first");
        assertThat(proxyServer.proxyAuthorizationHeadersForPath("http://example.com/t1-first"))
            .contains(expectedAuth1);
        assertThat(proxyServer.proxyAuthorizationHeadersForPath("http://example.com/t1-first"))
            .doesNotContain(expectedAuth2);

        HttpResponseException unauthenticatedError =
            assertThrows(
                HttpResponseException.class,
                () -> executeProxyGet(transport2, "http://example.com/t2-noauth"));
        assertThat(unauthenticatedError.getStatusCode()).isEqualTo(407);
        assertThat(proxyServer.proxyAuthorizationHeadersForPath("http://example.com/t2-noauth"))
            .containsExactly((String) null);

        executeProxyGet(transport3, "http://example.com/t3-user2");
        assertThat(proxyServer.proxyAuthorizationHeadersForPath("http://example.com/t3-user2"))
            .contains(expectedAuth2);
        assertThat(proxyServer.proxyAuthorizationHeadersForPath("http://example.com/t3-user2"))
            .doesNotContain(expectedAuth1);

        executeProxyGet(transport1, "http://example.com/t1-second");
        assertThat(proxyServer.proxyAuthorizationHeadersForPath("http://example.com/t1-second"))
            .contains(expectedAuth1);
        assertThat(proxyServer.proxyAuthorizationHeadersForPath("http://example.com/t1-second"))
            .doesNotContain(expectedAuth2);
      } finally {
        transport1.shutdown();
        transport2.shutdown();
        transport3.shutdown();
      }
    }

    assertThat(Authenticator.getDefault()).isSameInstanceAs(sentinelAuthenticator);
  }

  @Test
  void createProxyAuthenticator_mutatingPasswordArrays_doesNotAffectCachedCredentials() {
    Proxy proxy = createHttpProxy("defensive-clone.example.com");
    char[] inputPassword = "secret".toCharArray();
    PasswordAuthentication inputAuth = new PasswordAuthentication("user", inputPassword);
    Authenticator authenticator =
        GcsHttpTransportFactory.createProxyAuthenticator(proxy, inputAuth);

    Arrays.fill(inputPassword, 'x');
    Arrays.fill(inputAuth.getPassword(), 'x');
    PasswordAuthentication firstLookup =
        requestProxyCredentials(
            authenticator, "defensive-clone.example.com", PROXY_PORT, RequestorType.PROXY);
    assertThat(firstLookup).isNotNull();
    char[] returnedPassword = firstLookup.getPassword();
    assertThat(returnedPassword).isEqualTo("secret".toCharArray());

    Arrays.fill(returnedPassword, 'y');
    PasswordAuthentication secondLookup =
        requestProxyCredentials(
            authenticator, "defensive-clone.example.com", PROXY_PORT, RequestorType.PROXY);
    assertThat(secondLookup).isNotNull();
    assertThat(secondLookup.getPassword()).isEqualTo("secret".toCharArray());

    Authenticator cachedLookup =
        GcsHttpTransportFactory.createProxyAuthenticator(
            proxy, new PasswordAuthentication("user", "secret".toCharArray()));
    assertThat(cachedLookup).isSameInstanceAs(authenticator);
  }

  @Test
  void createHttpTransport_perTransportProxyCredentials_takesPrecedenceOverDefaultAuthenticator()
      throws IOException {
    Authenticator previousDefault = Authenticator.getDefault();
    AtomicInteger defaultAuthenticatorCalls = new AtomicInteger();
    Authenticator defaultAuthenticator =
        new Authenticator() {
          @Override
          protected PasswordAuthentication getPasswordAuthentication() {
            defaultAuthenticatorCalls.incrementAndGet();
            return new PasswordAuthentication("default-user", "default-pass".toCharArray());
          }
        };
    Authenticator.setDefault(defaultAuthenticator);

    try (RecordingProxyServer proxyServer = new RecordingProxyServer()) {
      String proxyAddress = "127.0.0.1:" + proxyServer.getPort();
      GcsAuthOptions options =
          GcsAuthOptions.builder()
              .setAuthType(AuthType.UNAUTHENTICATED)
              .setProxyAddress(proxyAddress)
              .setProxyUsername(RedactedString.create("per-transport-user"))
              .setProxyPassword(RedactedString.create("per-transport-pass"))
              .build();
      HttpTransport transport =
          GcsHttpTransportFactory.createHttpTransport(options, TrustStoreSource.SYSTEM_DEFAULT);
      try {
        executeProxyGet(transport, "http://example.com/per-transport-precedence");

        List<String> authHeaders =
            proxyServer.proxyAuthorizationHeadersForPath(
                "http://example.com/per-transport-precedence");
        assertThat(authHeaders)
            .contains(basicAuthHeader("per-transport-user", "per-transport-pass"));
        assertThat(authHeaders).doesNotContain(basicAuthHeader("default-user", "default-pass"));
        assertThat(defaultAuthenticatorCalls.get()).isEqualTo(0);
        assertThat(Authenticator.getDefault()).isSameInstanceAs(defaultAuthenticator);
      } finally {
        transport.shutdown();
      }
    } finally {
      Authenticator.setDefault(previousDefault);
    }
  }

  private static void restoreSystemProperty(String propertyName, @Nullable String previousValue) {
    if (previousValue == null) {
      System.clearProperty(propertyName);
    } else {
      System.setProperty(propertyName, previousValue);
    }
  }

  private static Proxy createHttpProxy(String host) {
    return new Proxy(Proxy.Type.HTTP, InetSocketAddress.createUnresolved(host, PROXY_PORT));
  }

  @Nullable
  private static PasswordAuthentication requestProxyCredentials(
      Authenticator authenticator, @Nullable String host, int port, RequestorType requestorType) {
    return authenticator.requestPasswordAuthenticationInstance(
        host,
        /* addr= */ null,
        port,
        /* protocol= */ "http",
        /* prompt= */ "",
        /* scheme= */ "basic",
        /* url= */ null,
        requestorType);
  }

  private static String basicAuthHeader(String username, String password) {
    String token = Base64.getEncoder().encodeToString((username + ":" + password).getBytes(UTF_8));
    return "Basic " + token;
  }

  private static void executeProxyGet(HttpTransport transport, String url) throws IOException {
    HttpRequest request = transport.createRequestFactory().buildGetRequest(new GenericUrl(url));
    request.setConnectTimeout(5_000);
    request.setReadTimeout(5_000);
    HttpResponse response = request.execute();
    try {
      assertThat(response.getStatusCode()).isEqualTo(200);
    } finally {
      response.disconnect();
    }
  }

  private static final class RecordedProxyRequest {
    private final String requestLine;
    @Nullable private final String proxyAuthorization;

    RecordedProxyRequest(String requestLine, @Nullable String proxyAuthorization) {
      this.requestLine = requestLine;
      this.proxyAuthorization = proxyAuthorization;
    }
  }

  private static final class RecordingProxyServer implements AutoCloseable {
    private final ServerSocket serverSocket;
    private final ExecutorService executor;
    private final List<RecordedProxyRequest> requests = new CopyOnWriteArrayList<>();

    RecordingProxyServer() throws IOException {
      this.serverSocket = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
      this.executor = Executors.newSingleThreadExecutor();
      this.executor.execute(this::serve);
    }

    int getPort() {
      return serverSocket.getLocalPort();
    }

    List<String> proxyAuthorizationHeadersForPath(String targetUrl) {
      String targetToken = " " + targetUrl + " ";
      return requests.stream()
          .filter(request -> request.requestLine.contains(targetToken))
          .map(request -> request.proxyAuthorization)
          .collect(Collectors.toList());
    }

    private void serve() {
      try {
        while (!serverSocket.isClosed()) {
          try (Socket client = serverSocket.accept()) {
            client.setSoTimeout(5_000);
            handleClient(client);
          } catch (IOException ignored) {
            // Expected when closing the socket or on a transient client timeout.
          }
        }
      } finally {
        try {
          serverSocket.close();
        } catch (IOException ignored) {
          // Best-effort cleanup if the loop exits unexpectedly.
        }
      }
    }

    private void handleClient(Socket client) throws IOException {
      BufferedReader reader =
          new BufferedReader(new InputStreamReader(client.getInputStream(), US_ASCII));
      String requestLine = reader.readLine();
      if (requestLine == null) {
        return;
      }
      String proxyAuthorization = null;
      String header;
      while ((header = reader.readLine()) != null && !header.isEmpty()) {
        int colonIndex = header.indexOf(':');
        if (colonIndex > 0
            && header.substring(0, colonIndex).trim().equalsIgnoreCase("Proxy-Authorization")) {
          proxyAuthorization = header.substring(colonIndex + 1).trim();
        }
      }
      requests.add(new RecordedProxyRequest(requestLine, proxyAuthorization));

      OutputStream out = client.getOutputStream();
      if (proxyAuthorization == null) {
        out.write(
            ("HTTP/1.1 407 Proxy Authentication Required\r\n"
                    + "Proxy-Authenticate: Basic realm=\"test-proxy\"\r\n"
                    + "Content-Length: 0\r\n"
                    + "Connection: close\r\n\r\n")
                .getBytes(US_ASCII));
      } else {
        out.write(
            ("HTTP/1.1 200 OK\r\n" + "Content-Length: 2\r\n" + "Connection: close\r\n\r\n" + "ok")
                .getBytes(US_ASCII));
      }
      out.flush();
    }

    @Override
    public void close() throws IOException {
      try {
        serverSocket.close();
      } finally {
        executor.shutdownNow();
        try {
          executor.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    }
  }
}
