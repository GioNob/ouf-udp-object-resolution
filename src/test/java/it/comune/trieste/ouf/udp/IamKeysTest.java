package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.nimbusds.jose.*;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.*;
import java.time.*;
import java.util.List;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import org.springframework.security.oauth2.jwt.JwtException;

class IamKeysTest {
  final Clock clock=mock(Clock.class);
  void at(long second){when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(second));}
  final String issuer="https://issuer";
  final AtomicInteger calls=new AtomicInteger();
  String keys;
  IamKeys decoder=new IamKeys(issuer,"udp",clock,url->{
    if(url.equals(issuer+"/keys"))return LotContract.read(keys);
    calls.incrementAndGet();
    if(keys==null)throw new StartupCheck.Waiting();
    return LotContract.JSON.createObjectNode().put("issuer",issuer).put("jwks_uri",issuer+"/keys");
  },Duration.ofMinutes(15));

  @Test void coldOutageRotationProxyExpiryAndExplicitWithdrawal() throws Exception {
    var pair=new RSAKeyGenerator(2048).keyID("a").generate();
    String good=new com.nimbusds.jose.jwk.JWKSet(pair.toPublicJWK()).toString();
    var jwt=new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("a").build(),
        new JWTClaimsSet.Builder().issuer(issuer).audience("udp").subject("user").build());
    jwt.sign(new RSASSASigner(pair));
    var other=new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("b").build(),jwt.getJWTClaimsSet());
    other.sign(new RSASSASigner(pair));
    at(0);
    decoder.check.poll();
    assertThatThrownBy(()->decoder.decode(jwt.serialize())).isInstanceOf(JwtException.class);
    keys=good;
    at(6);
    decoder.check.poll();
    for(int i=0;i<30;i++){
      at(6+i);
      assertThatThrownBy(()->decoder.decode(other.serialize())).isInstanceOf(JwtException.class);
      decoder.check.poll();
    }
    assertThat(calls.get()).isEqualTo(3);
    keys="<html>";
    at(36);
    decoder.check.poll();
    assertThat(calls.get()).isEqualTo(4);
    for(String invalid:List.of("{}","{\"keys\":[{}]}","{\"keys\":[{\"kty\":\"other\"}]}")){
      keys=invalid;
      at(calls.get()*80);
      decoder.check.poll();
      assertThat(decoder.decode(jwt.serialize()).getSubject()).isEqualTo("user");
    }
    at(906);
    assertThatThrownBy(()->decoder.decode(jwt.serialize())).isInstanceOf(JwtException.class);
    keys=good;
    decoder.check.poll();
    assertThat(decoder.ready()).isTrue();
    keys="{\"keys\":[]}";
    at(966);
    decoder.check.poll();
    assertThat(decoder.ready()).isFalse();
    keys=good;
    at(972);
    decoder.check.poll();
    assertThat(decoder.ready()).isTrue();
  }

  @Test void wrongIssuerCannotWithdrawKeysOrExtendTheConfiguredLifetime() throws Exception {
    var issuerName=new AtomicReference<>(issuer);
    var publicKeys=new AtomicReference<>(new com.nimbusds.jose.jwk.JWKSet(new RSAKeyGenerator(2048).generate().toPublicJWK()).toString());
    var keys=new IamKeys(issuer,"udp",clock,url->url.endsWith("/keys")?LotContract.read(publicKeys.get()):
        LotContract.JSON.createObjectNode().put("issuer",issuerName.get()).put("jwks_uri",issuer+"/keys"),Duration.ofSeconds(80));
    at(0);
    keys.check.poll();
    issuerName.set("https://other");
    publicKeys.set("{\"keys\":[]}");
    at(40);
    keys.check.poll();
    assertThat(keys.ready()).isTrue();
    at(80);
    assertThat(keys.ready()).isFalse();
  }

  @Test void transportKeepsVerifiedKeysAcrossHttpAndNetworkFailures() throws Exception {
    var client=mock(java.net.http.HttpClient.class);
    var transport=new IamKeys.Transport(clock,client,LotContract.JSON);
    var status=new AtomicInteger(200);
    var good=new com.nimbusds.jose.jwk.JWKSet(new RSAKeyGenerator(2048).generate().toPublicJWK()).toString();
    var metadata=LotContract.JSON.createObjectNode().put("issuer",issuer).put("jwks_uri",issuer+"/keys").toString();
    when(client.sendAsync(any(),any())).thenAnswer(call->{
      if(status.get()==0)return java.util.concurrent.CompletableFuture.failedFuture(new java.io.IOException());
      java.net.http.HttpRequest request=call.getArgument(0);
      java.net.http.HttpResponse<byte[]> response=mock();
      when(response.statusCode()).thenReturn(status.get());
      when(response.headers()).thenReturn(java.net.http.HttpHeaders.of(java.util.Map.of("Retry-After",List.of("??")),(k,v)->true));
      when(response.body()).thenReturn((request.uri().getPath().equals("/keys")?good:metadata).getBytes(java.nio.charset.StandardCharsets.UTF_8));
      return java.util.concurrent.CompletableFuture.completedFuture(response);
    });
    var keys=new IamKeys(issuer,"udp",clock,transport,Duration.ofMinutes(15));
    at(0);
    keys.check.poll();
    int time=0;
    for(int code:new int[]{404,408,425,429,500,502,599,0}){
      status.set(code);
      at(time+=72);
      keys.check.poll();
      assertThat(keys.check.state()).isEqualTo(StartupCheck.State.WAITING);
      assertThat(keys.ready()).isTrue();
    }
    at(900);
    assertThat(keys.ready()).isFalse();
    status.set(200);
    keys.check.poll();
    assertThat(keys.ready()).isTrue();
  }

  @Test void restartRespectsTheIssuerDeadline(){
    var store=mock(ReadDeadlines.class);
    var due=new AtomicReference<>(Instant.MIN);
    when(store.load(anyString())).thenAnswer(c->due.get());
    when(store.extend(anyString(),any())).thenAnswer(c->{due.set(c.getArgument(1));return due.get();});
    for(int boot=0;boot<2;boot++){
      var instance=new IamKeys(issuer,"udp",clock,url->{
        calls.incrementAndGet();
        throw IamKeys.failure(429,List.of("3600"),clock.instant());
      },Duration.ofMinutes(15));
      instance.persist(store);
      for(int second=0;second<60;second++){
        at(boot*60+second);
        instance.check.poll();
        instance.check.requestRefresh();
      }
      assertThat(calls.get()).isOne();
      if(boot==1){
        at(3599);instance.check.poll();
        assertThat(calls.get()).isOne();
        at(3600);instance.check.poll();
        assertThat(calls.get()).isEqualTo(2);
      }
    }
  }

  @Test void offlineStoreDefersColdProbesAcrossRestarts(){
    var store=mock(ReadDeadlines.class);
    when(store.load(anyString())).thenThrow(new IllegalStateException());
    for(int boot=0;boot<3;boot++){
      var instance=new IamKeys(issuer,"udp",clock,url->{
        calls.incrementAndGet();
        throw new StartupCheck.Waiting();
      },Duration.ofMinutes(15));
      instance.persist(store);
      for(int i=0;i<100;i++){at(boot*7200+i*72);instance.check.requestRefresh();instance.check.poll();}
      assertThat(calls.get()).isZero();
      if(boot==2){
        doReturn(Instant.EPOCH.plusSeconds(23000)).when(store).load(anyString());
        at(22000);instance.check.poll();
        assertThat(calls.get()).isZero();
        at(23000);instance.check.poll();
        assertThat(calls.get()).isOne();
      }
    }
  }

  @Test void retryAfterIsAFloorEvenForRotation(){
    var count=new AtomicInteger();
    var check=new StartupCheck(clock,60,()->{
      if(count.incrementAndGet()==1)throw IamKeys.failure(503,List.of("Thu, 1 Jan 1970 01:00:00 GMT"),clock.instant());
    });
    at(0);
    check.poll();
    check.requestRefresh();
    at(3599);
    check.poll();
    assertThat(count.get()).isOne();
    at(3600);
    check.poll();
    assertThat(count.get()).isEqualTo(2);
  }

  @Test void databaseAndIamAreBothRequired() throws Exception {
    var source=mock(javax.sql.DataSource.class);
    var connection=mock(java.sql.Connection.class);
    when(source.getConnection()).thenReturn(connection);
    when(connection.isValid(2)).thenReturn(true);
    org.springframework.beans.factory.ObjectProvider<org.springframework.security.oauth2.jwt.JwtDecoder> provider=mock();
    when(provider.getIfAvailable()).thenReturn(decoder);
    var startup=new StartupAvailability(source,mock(),provider,clock);
    at(0);
    startup.run(null);
    assertThat(startup.health().getStatus()).isEqualTo(org.springframework.boot.health.contributor.Status.OUT_OF_SERVICE);
    var response=new org.springframework.mock.web.MockHttpServletResponse();
    startup.startupBarrier().getFilter().doFilter(new org.springframework.mock.web.MockHttpServletRequest("GET","/work"),
        response,new org.springframework.mock.web.MockFilterChain());
    assertThat(response.getStatus()).isEqualTo(503);
    keys=new com.nimbusds.jose.jwk.JWKSet(new RSAKeyGenerator(2048).generate().toPublicJWK()).toString();
    at(6);
    decoder.check.poll();
    assertThat(startup.health().getStatus()).isEqualTo(org.springframework.boot.health.contributor.Status.UP);
    startup.stop();
  }

  @Test void hoursOfErrorsDoNotDisableChecks(){
    var elapsed=new AtomicLong();
    when(clock.instant()).thenAnswer(call->Instant.EPOCH.plusSeconds(elapsed.get()));
    for(int code:new int[]{404,408,425,429,500,501,599}){
      var count=new AtomicInteger();
      var check=new StartupCheck(clock,60,()->{
        if(count.incrementAndGet()<=2400)throw IamKeys.failure(code,List.of("bad"),clock.instant());
      });
      for(int i=0;i<=2400;i++){elapsed.set(i*72L);check.poll();}
      assertThat(check.result().started()).isTrue();
    }
    assertThat(IamKeys.failure(429,List.of("999999"),Instant.EPOCH).until).isEqualTo(Instant.EPOCH.plusSeconds(999999));
    assertThatThrownBy(()->new IamKeys("broken","udp",clock,null,Duration.ofMinutes(1)))
        .hasMessageContaining("IAM");
  }
}
