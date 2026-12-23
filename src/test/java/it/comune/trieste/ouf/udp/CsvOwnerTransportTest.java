package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.http.*;
import java.security.cert.X509Certificate;
import java.util.*;
import java.util.concurrent.*;
import javax.net.ssl.SSLSession;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class CsvOwnerTransportTest {
  @Test void onlyExactReadRouteWithMtlsBoundedBodyAndNoMutationKey() throws Exception {
    var gateway=spy(new PublishedRuntimeConfiguration(new ObjectMapper(),"https://gateway.invalid","legacy",
        "tenant",new ReferenceBatchSettings(100,10,10,100,1,1,1)));
    var http=mock(HttpClient.class);
    ReflectionTestUtils.setField(gateway,"http",http);
    doReturn("synthetic").when(gateway).csvCredential("ouf.onboarding.lot-run.read");
    var reply=mock(HttpResponse.class);
    var tls=mock(SSLSession.class);
    when(reply.sslSession()).thenReturn(Optional.of(tls));
    when(reply.statusCode()).thenReturn(200);
    when(reply.headers()).thenReturn(HttpHeaders.of(Map.of("Content-Type",List.of("application/json")),(a,b)->true));
    when(reply.body()).thenReturn(new byte[]{1});
    when(http.sendAsync(any(),any())).thenAnswer(call->{
      var request=call.<HttpRequest>getArgument(0);
      assertThat(request.uri().toString()).isEqualTo("https://gateway.invalid/api/internal/v1/onboarding/lot-runs/resolve");
      assertThat(request.method()).isEqualTo("POST");
      assertThat(request.headers().firstValue("Idempotency-Key")).isEmpty();
      assertThat(request.headers().firstValue("Authorization")).contains("Bearer synthetic");
      assertThat(request.timeout().orElseThrow().toSeconds()).isEqualTo(4);
      var info=mock(HttpResponse.ResponseInfo.class);
      when(info.statusCode()).thenReturn(200);
      var subscriber=call.<HttpResponse.BodyHandler<byte[]>>getArgument(1).apply(info);
      subscriber.onSubscribe(mock(Flow.Subscription.class));
      subscriber.onNext(List.of(java.nio.ByteBuffer.allocate(8193)));
      assertThat(subscriber.getBody().toCompletableFuture()).isCompletedExceptionally();
      return CompletableFuture.completedFuture(reply);
    });
    var query=LotContract.JSON.createObjectNode().put("sourceId","s").put("operation","RAW")
        .put("ingestionRunId",UUID.randomUUID().toString());
    assertThatThrownBy(()->gateway.ownerRead("lot-runs",query)).isInstanceOf(PublicationAccessFailure.class);
    var cert=mock(X509Certificate.class);
    when(tls.getLocalCertificates()).thenReturn(new X509Certificate[]{cert});
    assertThat(gateway.ownerRead("lot-runs",query)).containsExactly(1);
    verify(cert).checkValidity();
    verify(gateway,times(2)).csvCredential("ouf.onboarding.lot-run.read");
    var limit=query.deepCopy();
    int padding=4096-LotContract.JSON.writeValueAsBytes(query).length;
    limit.put("sourceId","s".repeat(1+padding));
    assertThat(gateway.ownerRead("lot-runs",limit)).containsExactly(1);
    limit.put("sourceId","s".repeat(2+padding));
    assertThatThrownBy(()->gateway.ownerRead("lot-runs",limit)).isInstanceOf(PublicationAccessFailure.class);
    verify(http,times(3)).sendAsync(any(),any());
    for(int status=500;status<600;status++){
      when(reply.statusCode()).thenReturn(status);
      assertThatThrownBy(()->gateway.ownerRead("lot-runs",query)).as("HTTP %s",status)
          .isInstanceOfSatisfying(PublicationAccessFailure.class,e->assertThat(e.retryable()).isTrue());
    }
    when(reply.statusCode()).thenReturn(200);
    assertThat(gateway.ownerRead("lot-runs",query)).containsExactly(1);
    when(reply.statusCode()).thenReturn(403);
    assertThatThrownBy(()->gateway.ownerRead("lot-runs",query)).isInstanceOfSatisfying(PublicationAccessFailure.class,
        e->assertThat(e.retryable()).isFalse());
  }
}
