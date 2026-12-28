package it.comune.trieste.ouf.udp;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.*;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.ssl.*;
import org.springframework.test.util.ReflectionTestUtils;

class GatewaySslTest {
  @TempDir Path temp;

  private PublishedRuntimeConfiguration runtime() throws Exception {
    var file = Files.writeString(temp.resolve("fixture"), "dummy");
    return new PublishedRuntimeConfiguration(new ObjectMapper(), "https://gateway.invalid",
        file.toString(), "tenant", new ReferenceBatchSettings(100, 1, 1, 100, 1, 1, 1));
  }

  private static SslBundle bundle() throws Exception {
    var context = SSLContext.getInstance("TLS");
    context.init(null, null, null);
    var bundle = mock(SslBundle.class);
    when(bundle.createSslContext()).thenReturn(context);
    return bundle;
  }

  @Test void noIngressKeepsJdkDefaults() throws Exception {
    var runtime = runtime();
    var registry = new DefaultSslBundleRegistry();
    registry.registerBundle("other", bundle());
    runtime.configureGatewayTls(registry);
    var client = runtime.gatewayClient();
    assertSame(SSLContext.getDefault(), client.sslContext());
    assertEquals(Duration.ofSeconds(3), client.connectTimeout().orElseThrow());
    assertEquals(HttpClient.Redirect.NEVER, client.followRedirects());
  }

  @Test void failedRenewalRetriesWithoutFallingBackToDefaultTls() throws Exception {
    var runtime = runtime();
    var registry = new DefaultSslBundleRegistry();
    registry.registerBundle("ingresso", bundle());
    runtime.configureGatewayTls(registry);
    var original = runtime.gatewayClient();
    var next = bundle();
    var context = next.createSslContext();
    when(next.createSslContext()).thenThrow(new IllegalStateException()).thenReturn(context);
    registry.updateBundle("ingresso", next);
    assertThrows(PublicationAccessFailure.class, runtime::gatewayClient);
    var renewed = runtime.gatewayClient();
    assertNotSame(original, renewed);
    assertSame(context, renewed.sslContext());
  }

  @Test void renewalReplacesClientWhilePreviousExchangeFinishes() throws Exception {
    var runtime = runtime();
    var registry = new DefaultSslBundleRegistry();
    var first = bundle();
    registry.registerBundle("ingresso", first);
    runtime.configureGatewayTls(registry);
    var original = runtime.gatewayClient();
    assertSame(first.createSslContext(), original.sslContext());
    assertSame(original, runtime.gatewayClient());

    var pending = new CompletableFuture<HttpResponse<byte[]>>();
    var sent = new CountDownLatch(1);
    var transport = mock(HttpClient.class);
    when(transport.<byte[]>sendAsync(any(), any())).thenAnswer(call -> {
      sent.countDown();
      return pending;
    });
    ReflectionTestUtils.setField(runtime, "http", transport);
    var response = mock(HttpResponse.class);
    when(response.statusCode()).thenReturn(200);
    when(response.headers()).thenReturn(HttpHeaders.of(Map.of(), (k,v) -> true));
    var next = bundle();
    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      var result = executor.submit(() -> runtime.exchange("/api/onboarding/test", null));
      try {
        assertTrue(sent.await(3, TimeUnit.SECONDS));
        registry.updateBundle("ingresso", next);
        var renewed = runtime.gatewayClient();
        assertNotSame(original, renewed);
        assertSame(next.createSslContext(), renewed.sslContext());
        assertEquals(HttpClient.Redirect.NEVER, renewed.followRedirects());
        assertFalse(pending.isDone());
      } finally {
        pending.complete(response);
      }
      assertSame(response, result.get(2, TimeUnit.SECONDS));
    }
  }
}
