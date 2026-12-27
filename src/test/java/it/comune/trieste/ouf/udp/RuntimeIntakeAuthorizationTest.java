package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import it.comune.trieste.ouf.authorization.TestAuthorization;
import java.util.Set;
import java.util.List;
import java.security.cert.*;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.server.ResponseStatusException;

class RuntimeIntakeAuthorizationTest {
  @Test void outcomeRequiresTheConfiguredWorkloadAndTenantGrant(){
    var guard=new RuntimeIntakeAuthorization("tenant-a","ingestion");
    var request=new MockHttpServletRequest();
    TestAuthorization.bind(request,"ingestion","SERVICE",Set.of("udp.candidate.write"));
    assertThat(guard.requireOutcomes(request,"roads","run")).isEqualTo("tenant-a");
    for(var other:java.util.List.of(new RuntimeIntakeAuthorization("tenant-b","ingestion"),
        new RuntimeIntakeAuthorization("tenant-a","other"),new RuntimeIntakeAuthorization("tenant-a","")))
      assertThatThrownBy(()->other.requireOutcomes(request,"roads","run")).isInstanceOf(ResponseStatusException.class);
  }
  @Test void onlyServiceWithExactTenantAndCapabilityCanWrite(){
    var guard=new RuntimeIntakeAuthorization("tenant-a");
    var service=new MockHttpServletRequest();TestAuthorization.bind(service,"ingestion","SERVICE",Set.of("datalake.write"));
    assertThat(guard.require(service,"datalake.write","source","run")).isEqualTo("tenant-a");
    assertThatThrownBy(()->guard.require(service,"udp.candidate.write","source","run")).isInstanceOf(ResponseStatusException.class);
    assertThatThrownBy(()->new RuntimeIntakeAuthorization("tenant-b").require(service,"datalake.write","source","run")).isInstanceOf(ResponseStatusException.class);
    var human=new MockHttpServletRequest();TestAuthorization.bind(human,"person","HUMAN",Set.of("datalake.write"));
    assertThatThrownBy(()->guard.require(human,"datalake.write","source","run")).isInstanceOf(ResponseStatusException.class);
    var forged=new MockHttpServletRequest();forged.addHeader("X-Principal-Type","SERVICE");forged.addHeader("X-Capabilities","datalake.write");
    assertThatThrownBy(()->guard.require(forged,"datalake.write","source","run")).isInstanceOf(ResponseStatusException.class);
  }
  static X509Certificate leaf(String name) throws Exception {
    try(var input=RuntimeIntakeAuthorizationTest.class.getResourceAsStream("/vettori/"+name+".pem")){
      return (X509Certificate)CertificateFactory.getInstance("X.509").generateCertificate(input);
    }
  }

  @Test void onlyTheRenewedGatewayKeepsTheOriginalPin() throws Exception {
    var first=leaf("primo");
    assertThat(leaf("rinnovato").getPublicKey()).isNotEqualTo(first.getPublicKey());
    var auth=new RuntimeIntakeAuthorization("tenant-a");
    auth.deferred=true;
    auth.gatewayCertificate=RuntimeIntakeAuthorization.fingerprint(first);
    var request=new MockHttpServletRequest();
    request.setSecure(true);
    request.addHeader("X-OUF-Source-Binding","OWNER");
    for(String name:List.of("primo","rinnovato","altro-ruolo","altra-installazione","due-uri","forma-errata")){
      var cert=leaf(name);
      cert.verify(leaf("ca").getPublicKey());
      request.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{cert});
      if(name.equals("primo") || name.equals("rinnovato"))assertThat(auth.ownerBound(request)).isTrue();
      else assertThatThrownBy(()->auth.ownerBound(request)).as(name).isInstanceOf(ResponseStatusException.class);
    }
    var expired=org.mockito.Mockito.mock(X509Certificate.class);
    org.mockito.Mockito.doThrow(new CertificateExpiredException()).when(expired).checkValidity();
    org.mockito.Mockito.when(expired.getSubjectAlternativeNames()).thenReturn(first.getSubjectAlternativeNames());
    request.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{expired});
    assertThatThrownBy(()->auth.ownerBound(request)).isInstanceOf(ResponseStatusException.class);
  }

  @Test void tlsRejectsTheSameLeafWithoutItsIssuingAuthority() throws Exception {
    var chain=new X509Certificate[]{leaf("rinnovato")};
    for(String anchor:List.of("ca","senza-uri")){
      var store=java.security.KeyStore.getInstance("PKCS12");
      store.load(null,null);
      store.setCertificateEntry("anchor",leaf(anchor));
      var factory=javax.net.ssl.TrustManagerFactory.getInstance("PKIX");
      factory.init(store);
      var trust=(javax.net.ssl.X509TrustManager)factory.getTrustManagers()[0];
      if(anchor.equals("ca"))trust.checkClientTrusted(chain,"EC");
      else assertThatThrownBy(()->trust.checkClientTrusted(chain,"EC")).isInstanceOf(CertificateException.class);
    }
  }

  @Test void commonTlsIdentities() throws Exception {
    try(var input=getClass().getResourceAsStream("/vettori/vettori.json")){
      var vectors=LotContract.JSON.readTree(input).get("vectors");
      for(var entry:vectors.properties()){
        var cert=leaf(entry.getKey());
        cert.verify(leaf("ca").getPublicKey());
        if(entry.getValue().isNull())
          assertThatThrownBy(()->RuntimeIntakeAuthorization.fingerprint(cert)).isInstanceOf(ResponseStatusException.class);
        else assertThat(RuntimeIntakeAuthorization.fingerprint(cert)).as(entry.getKey()).isEqualTo("sha256:"+entry.getValue().asText());
      }
    }
  }
}
