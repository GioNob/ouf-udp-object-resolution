package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import it.comune.trieste.ouf.authorization.TestAuthorization;
import java.security.cert.X509Certificate;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.server.ResponseStatusException;

class CsvOwnerBoundaryTest {
  private final RuntimeIntakeAuthorization auth=new RuntimeIntakeAuthorization("tenant-a","ingestion");
  private final LakeLifecycleService lake=mock(LakeLifecycleService.class);
  private final RuntimeLakeApi api=new RuntimeLakeApi(auth,lake,1,"AUDIT","OPEN");
  private final RuntimeLakeApi.Write raw=new RuntimeLakeApi.Write(UUID.randomUUID().toString(),"roads","record","object",
      "RAW","e30=",RuntimeLakeApi.hash(new byte[]{123,125}),"raw:synthetic");

  private MockHttpServletRequest request(String... headers){
    var r=new MockHttpServletRequest();
    TestAuthorization.bind(r,"ingestion","SERVICE",Set.of("datalake.write"));
    for(String h:headers)r.addHeader("X-OUF-Source-Binding",h);
    return r;
  }

  @Test void a15MissingProofAndForgedOwnerCannotEvenStageRaw(){
    for(var r:List.of(request("OWNER"),request("owner"),request("OWNER","OWNER"),request("OWNER,OWNER"))){
      assertThatThrownBy(()->api.store(raw,r)).isInstanceOfSatisfying(ResponseStatusException.class,
          e->assertThat(e.getStatusCode().value()).isEqualTo(403));
    }
    verifyNoInteractions(lake);
  }

  @Test void arbitraryClientCertificateCannotChooseOwner() throws Exception {
    var r=request("OWNER");
    r.setSecure(true);
    var cert=mock(X509Certificate.class);
    when(cert.getExtendedKeyUsage()).thenReturn(null);
    when(cert.getEncoded()).thenReturn(new byte[]{1,2});
    r.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{cert});
    auth.deferred=true;
    auth.issuer="fixture-issuer";
    auth.audience="fixture-audience";
    assertThatThrownBy(()->auth.admitIngestion(r,"datalake.write")).isInstanceOf(ResponseStatusException.class);
  }

  @Test void a15PinnedGatewayRequiresOneScopeAndCurrentOwnerBeforeRaw() throws Exception {
    var request=request("OWNER");
    request.setSecure(true);
    var cert=mock(X509Certificate.class);
    when(cert.getEncoded()).thenReturn(new byte[]{1,2});
    when(cert.getExtendedKeyUsage()).thenReturn(null);
    request.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{cert});
    auth.deferred=true;
    auth.gatewayCertificate=RuntimeIntakeAuthorization.fingerprint(cert);
    auth.issuer="fixture-issuer";
    auth.audience="fixture-audience";
    var client=mock(CsvOwnerClient.class);
    api.runs=new CsvRunAuthority(null,null,null,client);
    doThrow(PublicationAccessFailure.status(403,null,java.time.Instant.now())).when(client).run(any(),any(),any(),any());
    assertThatThrownBy(()->api.store(raw,request)).isInstanceOf(PublicationAccessFailure.class);
    verify(client).run("tenant-a","roads",raw.runId(),CsvOwnerClient.Operation.RAW);
    TestAuthorization.bind(request,"ingestion","SERVICE",Set.of("datalake.write","other"));
    assertThatThrownBy(()->api.store(raw,request)).isInstanceOf(ResponseStatusException.class);
    verifyNoMoreInteractions(client);
    verifyNoInteractions(lake);
  }

  @Test void withoutBindingTheHistoricalRawPathRemainsAvailable(){
    var stop=new IllegalStateException("entered legacy store");
    when(lake.store(any(),eq("tenant-a"),eq("roads"),eq("record"),eq("RAW"),any(),any(),any(),any(),eq(raw.runId())))
        .thenThrow(stop);
    assertThatThrownBy(()->api.store(raw,request())).isSameAs(stop);
  }
}
