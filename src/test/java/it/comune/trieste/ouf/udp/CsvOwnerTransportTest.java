package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.*;
import java.security.cert.X509Certificate;
import java.util.*;
import java.util.concurrent.*;
import javax.net.ssl.SSLSession;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class CsvOwnerTransportTest {
  @Test void exactCsvReadsAcrossReplacement() throws Exception {
    var versions=CsvLocalKeyTest.vector(1);
    // The shared examples are revisions of one practice. Give the replacement its own approved version.
    var second=(ObjectNode)versions.get("revision2");
    var replacement=(ObjectNode)second.get("mapping");
    String id=UUID.randomUUID().toString();
    var next=(ObjectNode)LotContract.read(second.get("configuration").toString()
        .replace(replacement.get("onboardingVersionId").asText(),id));
    next.put("checksum",LotContract.unsigned(next,"checksum"));
    second.set("configuration",next);
    replacement.put("onboardingVersionId",id);
    ((ObjectNode)replacement.get("scope"))
        .put("bundleRef",id+":"+next.get("bundleVersion").asText()+":"+next.get("checksum").asText());
    replacement.put("bundleHash",LotContract.unsigned(replacement,"bundleHash"));
    for(String revision:List.of("revision1","revision2")){
      var pinned=versions.get(revision).get("mapping");
      var publication=versions.get(revision).get("configuration");
      var tenant=versions.get("tenant").asText();
      var gateway=spy(CsvLocalKeyTest.resolver(publication,tenant));
      gateway.lotContract=new LotContract(new FrozenContractValidator(LotContract.JSON),true);
      var http=mock(HttpClient.class);
      ReflectionTestUtils.setField(gateway,"http",http);
      doReturn("synthetic").when(gateway).csvCredential("ouf.onboarding.configuration.read");
      var tls=mock(SSLSession.class);
      var cert=mock(X509Certificate.class);
      when(tls.getLocalCertificates()).thenReturn(new X509Certificate[]{cert});
      var envelope=LotContract.JSON.createObjectNode().put("tenantId",tenant)
          .put("sourceId",versions.get("sourceId").asText()).put("sourceStatus","ENABLED")
          .put("onboardingVersionId",pinned.get("onboardingVersionId").asText())
          .put("checksum",publication.get("checksum").asText());
      envelope.set("bundle",publication);
      String query="?bundleRef="+java.net.URLEncoder.encode(pinned.at("/scope/bundleRef").asText(),java.nio.charset.StandardCharsets.UTF_8);
      String exact="/api/onboarding/v1/runtime/publications/resolve"+query;
      String mapping="/api/internal/v1/onboarding/mapping-bundles/resolve"+query;
      var statuses=new HashMap<String,Integer>();
      var bodies=new HashMap<String,com.fasterxml.jackson.databind.JsonNode>();
      bodies.put(exact,envelope);
      bodies.put(mapping,pinned);
      when(http.sendAsync(any(),any())).thenAnswer(call->{
        var request=call.<HttpRequest>getArgument(0);
        assertThat(request.method()).isEqualTo("GET");
        assertThat(request.headers().firstValue("Authorization")).contains("Bearer synthetic");
        // /active would still return revision1 during preparation.
        assertThat(request.uri().getHost()).isEqualTo("offline.invalid");
        String path=request.uri().getRawPath()+"?"+request.uri().getRawQuery();
        assertThat(path).isIn(exact,mapping);
        int status=statuses.getOrDefault(path,200);
        if(status==0)return CompletableFuture.failedFuture(new java.io.IOException("closed"));
        var reply=mock(HttpResponse.class);
        when(reply.sslSession()).thenReturn(Optional.of(tls));
        when(reply.statusCode()).thenReturn(status);
        when(reply.headers()).thenReturn(HttpHeaders.of(Map.of(),(a,b)->true));
        when(reply.body()).thenReturn(LotContract.JSON.writeValueAsBytes(bodies.get(path)));
        return CompletableFuture.completedFuture(reply);
      });
      LotCompatibility.nativePins(pinned,gateway.csvPublication(pinned));
      verify(http,times(2)).sendAsync(any(),any());
      for(String path:List.of(exact,mapping)){
        for(int status:new int[]{500,503,0}){
          statuses.put(path,status);
          var failure=catchThrowableOfType(PublicationAccessFailure.class,()->gateway.csvPublication(pinned));
          assertThat(failure.retryable()).as("%s HTTP %s",path,status).isTrue();
          assertThat(LotRetry.of(failure).temporary()).isTrue();
        }
        statuses.clear();
      }
      LotCompatibility.nativePins(pinned,gateway.csvPublication(pinned));
      // Once replaced, the old exact read is denied. A withdrawal between the two reads also vetoes the new one.
      boolean replaced=revision.equals("revision1");
      statuses.put(replaced?exact:mapping,403);
      assertThatThrownBy(()->gateway.csvPublication(pinned)).as(replaced?"superseded":"withdrawn")
          .isInstanceOf(PublicationAccessFailure.class).hasMessage("UDP_PUBLICATION_ACCESS_DENIED");
      statuses.clear();
      var other=versions.get(replaced?"revision2":"revision1");
      bodies.put(exact,envelope.deepCopy().put("checksum",other.at("/configuration/checksum").asText())
          .set("bundle",other.get("configuration")));
      assertThatThrownBy(()->gateway.csvPublication(pinned)).hasMessage("UDP_PINNED_PROFILE_INVALID");
      bodies.put(exact,envelope);
      bodies.put(mapping,other.get("mapping"));
      assertThatThrownBy(()->gateway.csvPublication(pinned)).hasMessage("UDP_PINNED_PROFILE_INVALID");
      bodies.put(mapping,pinned);
      envelope.put("sourceStatus","DISABLED");
      assertThatThrownBy(()->gateway.csvPublication(pinned)).hasMessage("UDP_LOT_REVOKED");
      envelope.put("sourceStatus","ENABLED").put("onboardingVersionId",UUID.randomUUID().toString());
      assertThatThrownBy(()->gateway.csvPublication(pinned)).hasMessage("UDP_PINNED_PROFILE_INVALID");
    }
  }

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
    // Only an answer of the owner refuses.
    for(int refused:new int[]{400,403,404,409,410,422}){
      when(reply.statusCode()).thenReturn(refused);
      waits(gateway,query,false,"HTTP "+refused);
    }
    // The token has just been replaced or has expired: the owner has not looked at the request.
    when(reply.statusCode()).thenReturn(401);
    waits(gateway,query,true,"HTTP 401");
    for(var header:List.of("Retry-After","X-RateLimit-Reset"))for(int status:new int[]{429,503}){
      when(reply.statusCode()).thenReturn(status);
      when(reply.headers()).thenReturn(HttpHeaders.of(Map.of(header,List.of("presto")),(a,b)->true));
      waits(gateway,query,true,status+" with an unreadable "+header);
    }
    when(reply.statusCode()).thenReturn(200);
    when(reply.headers()).thenReturn(HttpHeaders.of(Map.of("Content-Type",List.of("application/json")),(a,b)->true));
    doThrow(new java.security.cert.CertificateExpiredException()).when(cert).checkValidity();
    waits(gateway,query,true,"own certificate expired");
    doNothing().when(cert).checkValidity();
    for(var broken:List.of(new java.net.UnknownHostException("owner"),new java.io.IOException("closed"),
        new java.nio.channels.ClosedChannelException(),new javax.net.ssl.SSLHandshakeException("expired"),new java.net.ConnectException())){
      doReturn(CompletableFuture.failedFuture(broken)).when(http).sendAsync(any(),any());
      waits(gateway,query,true,broken.toString());
    }
    doReturn(CompletableFuture.completedFuture(reply)).when(http).sendAsync(any(),any());
    assertThat(gateway.ownerRead("lot-runs",query)).containsExactly(1);
    var info429=mock(HttpResponse.ResponseInfo.class);
    when(info429.statusCode()).thenReturn(429);
    when(reply.statusCode()).thenReturn(429);
    when(reply.headers()).thenReturn(HttpHeaders.of(Map.of("Retry-After",List.of("60")),(a,b)->true));
    doAnswer(call->{
      var sub=call.<HttpResponse.BodyHandler<byte[]>>getArgument(1).apply(info429);
      sub.onSubscribe(mock(Flow.Subscription.class));
      sub.onNext(List.of(java.nio.ByteBuffer.allocate(8193)));
      sub.onComplete();
      return sub.getBody().thenApply(bytes->reply).toCompletableFuture();
    }).when(http).sendAsync(any(),any());
    assertThatThrownBy(()->gateway.ownerRead("lot-runs",query)).isInstanceOfSatisfying(PublicationAccessFailure.class,e->{
      assertThat(e.retryable()).isTrue();
      assertThat(e.retryNotBefore()).isAfter(java.time.Instant.now().plusSeconds(50));
    });
  }
  private static void waits(PublishedRuntimeConfiguration gateway,com.fasterxml.jackson.databind.JsonNode query,boolean wait,String why){
    assertThatThrownBy(()->gateway.ownerRead("lot-runs",query)).as(why).isInstanceOfSatisfying(PublicationAccessFailure.class,
        e->assertThat(e.retryable()).as(why).isEqualTo(wait));
  }
  @Test void gatewayRotationWaitsAndReadsReplacementToken(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
    var file=dir.resolve("synthetic");
    java.nio.file.Files.writeString(file,"first");
    var gateway=new PublishedRuntimeConfiguration(new ObjectMapper(),"https://gateway.invalid",file.toString(),
        "tenant",new ReferenceBatchSettings(100,10,10,100,1,1,1));
    var http=mock(HttpClient.class);
    ReflectionTestUtils.setField(gateway,"http",http);
    var reply=mock(HttpResponse.class);
    when(reply.headers()).thenReturn(HttpHeaders.of(Map.of(),(a,b)->true));
    when(reply.statusCode()).thenReturn(200);
    doReturn(CompletableFuture.failedFuture(new javax.net.ssl.SSLHandshakeException("rotation")),
        CompletableFuture.completedFuture(reply)).when(http).sendAsync(any(),any());
    assertThatThrownBy(()->gateway.exchange("/read",null))
        .isInstanceOfSatisfying(PublicationAccessFailure.class,e->assertThat(e.retryable()).isTrue());
    java.nio.file.Files.writeString(file,"second");
    assertThat(gateway.exchange("/read",null)).isSameAs(reply);
    verify(http).sendAsync(argThat(r->r.headers().firstValue("Authorization").orElseThrow().equals("Bearer second")),any());
  }
}
