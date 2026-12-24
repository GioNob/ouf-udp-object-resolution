package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import java.io.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.*;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.support.TransactionTemplate;

class LakeOriginalApiTest {
  private static final byte[] BODY={1,2,3};
  private final String run=UUID.randomUUID().toString();
  private final RuntimeIntakeAuthorization auth=mock(RuntimeIntakeAuthorization.class);
  private final LakeOriginals originals=mock(LakeOriginals.class);
  private final MockMvc http=MockMvcBuilders.standaloneSetup(new LakeOriginalApi(auth,originals)).build();
  private final UUID lake=UUID.randomUUID();
  private final Map<String,String> headers=new TreeMap<>(Map.of("Content-Type","application/octet-stream","Content-Length","3",
      "X-OUF-Source-Id","roads","X-OUF-Run-Id",run,"X-OUF-Content-Hash",RuntimeLakeApi.hash(BODY),
      "Idempotency-Key","original:"+run+":2","X-OUF-Media-Type","text/csv"));

  @BeforeEach void setup(){
    when(auth.require(any(),eq("datalake.write"),eq("roads"),eq(run))).thenReturn("tenant");
    when(originals.receive(any(),any(),anyBoolean(),any())).thenReturn(new LakeOriginals.Receipt(lake,false));
  }

  private MockHttpServletResponse send() throws Exception {return send(run,"2");}
  private MockHttpServletResponse send(String path,String part) throws Exception {
    var request=put(LakeOriginalApi.PATH,path,part).content(BODY);
    headers.forEach(request::header);
    return http.perform(request).andReturn().getResponse();
  }

  @Test void answersAsTheContractSays() throws Exception {
    var response=send();
    assertThat(response.getStatus()).isEqualTo(200);
    JsonNode body=LotContract.JSON.readTree(response.getContentAsByteArray());
    assertThat(body).isEqualTo(LotContract.JSON.createObjectNode().put("objectRef","lake://"+lake).put("part",2)
        .put("contentHash",RuntimeLakeApi.hash(BODY)).put("bytes",3).put("durable",true).put("duplicate",false));
    var schema=LotContract.JSON.readTree(new File("contracts/ouf.lot-bulk.v1/responses.schema.json"));
    var expected=new TreeSet<String>();
    schema.at("/$defs/original/required").forEach(n->expected.add(n.textValue()));
    var names=new TreeSet<String>();
    body.fieldNames().forEachRemaining(names::add);
    assertThat(names).isEqualTo(expected);
    assertThat(response.getHeader("Cache-Control")).isEqualTo("no-store");
    verify(originals).receive(eq(new LakeOriginals.Part("tenant","roads",run,2,RuntimeLakeApi.hash(BODY),3,"text/csv")),
        any(),eq(false),any());
  }

  @ParameterizedTest @CsvSource(nullValues="-",value={
      "Content-Length,-,411,UDP_LOT_LENGTH_REQUIRED","Content-Length,10485761,413,UDP_LOT_TOO_LARGE",
      "Content-Type,application/json,400,UDP_LOT_HEADER_INVALID","X-OUF-Media-Type,text/html,400,UDP_LOT_HEADER_INVALID",
      "X-OUF-Media-Type,-,400,UDP_LOT_HEADER_INVALID","X-OUF-Content-Hash,sha256:AB,400,UDP_LOT_HEADER_INVALID",
      "Idempotency-Key,original:other:2,400,UDP_LOT_HEADER_INVALID","X-OUF-Source-Id,-,400,UDP_LOT_HEADER_INVALID",
      "Transfer-Encoding,chunked,400,UDP_LOT_HEADER_INVALID","Content-Encoding,gzip,400,UDP_LOT_HEADER_INVALID",
      "Expect,100-continue,400,UDP_LOT_HEADER_INVALID"})
  void aWrongHeaderIsRefusedBeforeReading(String name,String value,int status,String code) throws Exception {
    if(value==null)headers.remove(name);
    else headers.put(name,value);
    // The mock request always has a length: only a missing header can tell.
    var request=new MockHttpServletRequest("PUT",LakeOriginalApi.PATH){
      @Override public ServletInputStream getInputStream(){throw new AssertionError("body read");}
      @Override public long getContentLengthLong(){return headers.containsKey("Content-Length")?Long.parseLong(headers.get("Content-Length")):-1;}
    };
    headers.forEach(request::addHeader);
    var api=new LakeOriginalApi(auth,originals);
    assertThatThrownBy(()->api.receive(run,"2",request)).isInstanceOfSatisfying(LotBulk.Refused.class,e->
        assertThat(e.status+" "+e.code).isEqualTo(status+" "+code));
    verifyNoInteractions(originals);
  }

  @Test void pathAndHeadersNameTheSamePart() throws Exception {
    assertThat(send(UUID.randomUUID().toString(),"2").getContentAsString()).contains("UDP_LOT_SCOPE_MISMATCH");
    for(String part:List.of("0","02","1","100001","x","99999999999"))assertThat(send(run,part).getStatus()).isEqualTo(400);
    headers.put("X-OUF-Run-Id","x");
    assertThat(send("x","2").getStatus()).isEqualTo(400);
    verifyNoInteractions(originals);
  }

  @Test void permissionComesFirst() throws Exception {
    doThrow(LotHead.denied()).when(auth).admitIngestion(any(),eq("datalake.write"));
    headers.clear();
    assertThat(send().getStatus()).isEqualTo(403);
    verifyNoInteractions(originals);
  }

  @Test void failuresKeepTheirMeaning() throws Exception {
    when(originals.receive(any(),any(),anyBoolean(),any())).thenThrow(new LotBulk.Refused(409,"UDP_ORIGINAL_CONFLICT"));
    var conflict=send();
    assertThat(conflict.getStatus()+conflict.getContentAsString()).isEqualTo("409{\"code\":\"UDP_ORIGINAL_CONFLICT\"}");
    reset(originals);
    when(originals.receive(any(),any(),anyBoolean(),any())).thenThrow(PublicationAccessFailure.network());
    var wait=send();
    assertThat(wait.getStatus()).isEqualTo(503);
    assertThat(wait.getHeader("Retry-After")).isEqualTo("5");
    reset(originals);
    when(originals.receive(any(),any(),anyBoolean(),any())).thenThrow(new org.springframework.dao.QueryTimeoutException("slow"));
    assertThat(send().getStatus()).isEqualTo(503);
  }

  @Test void absentUntilBothSwitchesAreOn(){
    var runner=new ApplicationContextRunner().withBean(JdbcClient.class,()->mock(JdbcClient.class))
        .withBean(TransactionTemplate.class,()->mock(TransactionTemplate.class))
        .withBean(LakeCatalogRepository.class,()->mock(LakeCatalogRepository.class))
        .withBean(RuntimeIntakeAuthorization.class,()->auth).withBean(CsvRunAuthority.class,()->mock(CsvRunAuthority.class))
        .withUserConfiguration(LakeOriginals.class,LakeOriginalApi.class);
    for(var on:List.of(List.<String>of(),List.of("ouf.udp.lot-bulk.enabled=true"),List.of("ouf.udp.deferred-visibility.enabled=true")))
      runner.withPropertyValues(on.toArray(String[]::new)).run(c->assertThat(c).hasNotFailed().doesNotHaveBean(LakeOriginalApi.class));
    runner.withPropertyValues("ouf.udp.lot-bulk.enabled=true","ouf.udp.deferred-visibility.enabled=true").run(c->{
      assertThat(c).hasNotFailed().hasSingleBean(LakeOriginalApi.class);
      assertThat(c.getBean(LakeOriginals.class).runs).isNotNull();
    });
  }
}
