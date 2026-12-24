package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.web.server.ResponseStatusException;

/** Statuses, codes and limits of the bulk routes through a real server. */
@SpringBootTest(webEnvironment=SpringBootTest.WebEnvironment.RANDOM_PORT,classes=LotGroupApiTest.Config.class)
@TestPropertySource(properties={"ouf.udp.deferred-visibility.enabled=true","ouf.udp.lot-bulk.enabled=true","spring.autoconfigure.exclude="
    +"org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration,"
    +"org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration"})
class LotGroupApiTest {
  @Import({LotGroupApi.class,LakeOriginalApi.class,LotApi.class,LotBulkDrainFilter.class,RuntimeIntakeBoundary.class,RuntimeIntakeSizeFilter.class,CsvOwnerFailures.class,RuntimeConflicts.class})
  static class Config extends RuntimeConflictsTest.Config {}

  /** The same server with the bulk routes off, as delivered. */
  @TestPropertySource(properties="ouf.udp.lot-bulk.enabled=false")
  static class Off extends LotGroupApiTest {
    @Test @Override void validMessagesGetTheAnswerOfTheContract() throws Exception {
      for(String path:List.of(LotBulk.MANIFESTS,LotBulk.GROUPS))
        assertThat(post(path,call("vectors/csv.json","groups")).statusCode()).as(path).isEqualTo(404);
    }
    @Override void refusalsCarryTheirCode(){}
    @Override void temporaryFailuresAskToRepeat(){}
    @Override void aHugeOrUnmeasuredBodyIsNotAwaited(){}
    @Override void aRefusalArrivesWholeAfterALargeBody(){}
    @Override void aTruncatedBodyHasNoEffect(){}
  }

  @Value("${local.server.port}") int port;
  @MockitoBean RuntimeIntakeAuthorization authorization;
  @MockitoBean LakeLifecycleService lake;
  @MockitoBean LotIntake intake;
  @MockitoBean LotContract contract;
  @MockitoBean LotGroupIntake groups;
  @MockitoBean LakeOriginals originals;

  @BeforeEach void setup(){
    org.springframework.test.util.ReflectionTestUtils.setField(groups,"bulk",new LotBulk(new FrozenContractValidator(LotContract.JSON)));
  }

  static JsonNode call(String file,String list) throws Exception {
    return LotBulkContractTest.load(LotBulkContractTest.PACK.resolve(file)).get(list).get(0);
  }

  HttpResponse<String> post(String path,JsonNode call) throws Exception {
    var request=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+port+path));
    call.get("headers").properties().forEach(h->{
      if(!h.getKey().equals("Content-Length"))request.header(h.getKey(),h.getValue().textValue());
    });
    return HttpClient.newHttpClient().send(request.POST(HttpRequest.BodyPublishers.ofString(
        LotBulkContractTest.canonical(call.get("body")))).build(),HttpResponse.BodyHandlers.ofString());
  }

  private static JsonNode schema(String name) throws Exception {
    var schema=(com.fasterxml.jackson.databind.node.ObjectNode)LotBulkContractTest.load(LotBulkContractTest.PACK.resolve("responses.schema.json"));
    return schema.put("$ref","#/$defs/"+name);
  }
  private static void conforms(String name,String body) throws Exception {
    new FrozenContractValidator(LotContract.JSON).validateDocument(schema(name),LotContract.read(body));
  }

  @Test void validMessagesGetTheAnswerOfTheContract() throws Exception {
    var examples=LotBulkContractTest.load(LotBulkContractTest.PACK.resolve("vectors/responses.json"));
    doReturn(examples.at("/manifest/0")).when(groups).announce(any(),any(),anyBoolean(),any());
    doReturn(examples.at("/group/1")).when(groups).receive(any(),any(),anyLong(),any(),anyBoolean(),any());
    for(var route:List.of(List.of(LotBulk.MANIFESTS,"manifests","manifest"),List.of(LotBulk.GROUPS,"groups","group"))){
      var answer=post(route.get(0),call("vectors/csv.json",route.get(1)));
      assertThat(answer.statusCode()).as(answer.body()).isEqualTo(200);
      assertThat(answer.headers().firstValue("Cache-Control")).hasValue("no-store");
      conforms(route.get(2),answer.body());
    }
  }

  @Test void refusalsCarryTheirCode() throws Exception {
    var call=call("vectors/csv.json","groups");
    for(var failure:List.of(new LotBulk.Refused(409,"UDP_LOT_GROUP_UNKNOWN"),new LotBulk.Refused(422,"UDP_LOT_KEY_REPEATED"),
        new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_STALE_BASE"),new IllegalArgumentException("value of the source"))){
      doThrow(failure).when(groups).receive(any(),any(),anyLong(),any(),anyBoolean(),any());
      var answer=post(LotBulk.GROUPS,call);
      String code=failure instanceof LotBulk.Refused r?r.code:failure instanceof ResponseStatusException s?s.getReason():"UDP_LOT_INVALID";
      assertThat(answer.statusCode()).isEqualTo(failure instanceof IllegalArgumentException?422:failure instanceof LotBulk.Refused r?r.status:409);
      assertThat(LotContract.read(answer.body()).path("code").textValue()).isEqualTo(code);
    }
    ((com.fasterxml.jackson.databind.node.ObjectNode)call.get("headers")).put("X-OUF-Run-Id","");
    var answer=post(LotBulk.GROUPS,call);
    assertThat(answer.statusCode()+answer.body()).contains("400","UDP_LOT_HEADER_INVALID");
  }

  @Test void temporaryFailuresAskToRepeat() throws Exception {
    doThrow(new CannotAcquireLockException("synthetic",new java.sql.SQLException("lock","55P03")))
        .when(groups).receive(any(),any(),anyLong(),any(),anyBoolean(),any());
    var answer=post(LotBulk.GROUPS,call("vectors/csv.json","groups"));
    assertThat(answer.statusCode()).isEqualTo(503);
    assertThat(answer.headers().firstValue("Retry-After")).hasValue("5");
    assertThat(answer.body()).isEmpty();
  }

  private static final String ORIGINAL="/api/internal/v1/lake/originals/00000000-0000-4000-8000-000000000001/parts/1";

  @Test void aHugeOrUnmeasuredBodyIsNotAwaited() throws Exception {
    for(String path:List.of(LotBulk.GROUPS,LotBulk.MANIFESTS,ORIGINAL))
      assertThat(raw(path,"Content-Length: "+(1L<<30),0)).as(path).contains("413","UDP_LOT_TOO_LARGE");
    for(String path:List.of(LotBulk.GROUPS,LotBulk.MANIFESTS))
      assertThat(raw(path,"Transfer-Encoding: chunked",0)).as(path).contains("411","UDP_LOT_LENGTH_REQUIRED");
    verify(groups,never()).receive(any(),any(),anyLong(),any(),anyBoolean(),any());
  }

  // The sender reads only after its last byte, like a proxy that forwards the body: a connection closed earlier loses the answer.
  @Test void aRefusalArrivesWholeAfterALargeBody() throws Exception {
    int body=8*1024*1024;
    for(String path:List.of(LotBulk.GROUPS,ORIGINAL))
      assertWhole(path,raw(path,"Content-Length: "+body,body),"400","UDP_LOT_HEADER_INVALID");
    assertWhole("too large",raw(LotBulk.MANIFESTS,"Content-Length: "+body,body),"413","UDP_LOT_TOO_LARGE");
    assertWhole("too large",raw(LotBulk.GROUPS,"Content-Length: "+(body+1),body+1),"413","UDP_LOT_TOO_LARGE");
    int original=LakeOriginalApi.BYTES+1;
    assertWhole("too large",raw(ORIGINAL,"Content-Length: "+original,original),"413","UDP_LOT_TOO_LARGE");
    doThrow(new ResponseStatusException(HttpStatus.FORBIDDEN)).when(authorization).admitIngestion(any(),anyString());
    for(String path:List.of(LotBulk.GROUPS,LotBulk.MANIFESTS,ORIGINAL))
      assertThat(raw(path,"Content-Length: "+body,body)).as(path).startsWith("HTTP/1.1 403").contains("\r\n\r\n");
  }
  private static void assertWhole(String name,String answer,String status,String code) throws Exception {
    assertThat(answer).as(name).startsWith("HTTP/1.1 "+status);
    String body=answer.substring(answer.indexOf("\r\n\r\n")+4),expected="{\"code\":\""+code+"\"}";
    if(answer.contains("Transfer-Encoding: chunked"))assertThat(body).as(name).contains(expected).endsWith("\r\n0\r\n\r\n");
    else assertThat(body).as(name).isEqualTo(expected);
  }

  @Test void aTruncatedBodyHasNoEffect() throws Exception {
    // The server answers to a sender already gone. No code of the contract: nothing tells the sender to stop.
    for(String path:List.of(LotBulk.GROUPS,LotBulk.MANIFESTS))
      assertThat(raw(path,"Content-Length: 2000000",1500000)).doesNotStartWith("HTTP/1.1 2").doesNotContain("\"code\"");
    verify(groups,never()).receive(any(),any(),anyLong(),any(),anyBoolean(),any());
    verify(groups,never()).announce(any(),any(),anyBoolean(),any());
  }

  private String raw(String path,String length,int sent) throws Exception {
    try(var socket=new Socket("127.0.0.1",port)){
      socket.setSoTimeout(3000);
      var out=socket.getOutputStream();
      out.write(((path.equals(ORIGINAL)?"PUT ":"POST ")+path+" HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\n"
          +length+"\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
      var block=new byte[65536];
      for(int left=sent;left>0;left-=block.length)out.write(block,0,Math.min(left,block.length));
      if(!length.endsWith(" "+sent) && sent>0)socket.shutdownOutput();
      var answer=new ByteArrayOutputStream();
      try{for(int c;(c=socket.getInputStream().read())>=0;)answer.write(c);}
      catch(SocketTimeoutException kept){} // The answer is here, the connection still open.
      return answer.toString(StandardCharsets.UTF_8);
    }catch(SocketException reset){return "CONNECTION LOST "+reset.getMessage();}
  }
}
