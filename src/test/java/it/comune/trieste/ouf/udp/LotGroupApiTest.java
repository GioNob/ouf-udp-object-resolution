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
  @Import({LotGroupApi.class,LotApi.class,RuntimeIntakeBoundary.class,RuntimeIntakeSizeFilter.class,CsvOwnerFailures.class,RuntimeConflicts.class})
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
    @Override void limitsApplyBeforeTheBodyIsRead(){}
    @Override void anUnknownCallerNeverReachesTheBody(){}
  }

  @Value("${local.server.port}") int port;
  @MockitoBean RuntimeIntakeAuthorization authorization;
  @MockitoBean LakeLifecycleService lake;
  @MockitoBean LotIntake intake;
  @MockitoBean LotContract contract;
  @MockitoBean LotGroupIntake groups;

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

  @Test void limitsApplyBeforeTheBodyIsRead() throws Exception {
    assertThat(raw(LotBulk.GROUPS,"Content-Length: "+(LotBulk.GROUP_BYTES+1))).contains("413","UDP_LOT_TOO_LARGE");
    assertThat(raw(LotBulk.MANIFESTS,"Content-Length: "+(LotBulk.MANIFEST_BYTES+1))).contains("413","UDP_LOT_TOO_LARGE");
    assertThat(raw(LotBulk.GROUPS,"Transfer-Encoding: chunked")).contains("411","UDP_LOT_LENGTH_REQUIRED");
    verify(groups,never()).receive(any(),any(),anyLong(),any(),anyBoolean(),any());
  }

  @Test void anUnknownCallerNeverReachesTheBody() throws Exception {
    doThrow(new ResponseStatusException(HttpStatus.FORBIDDEN)).when(authorization).admitIngestion(any(),eq("udp.candidate.write"));
    for(String path:List.of(LotBulk.MANIFESTS,LotBulk.GROUPS))assertThat(raw(path,"Content-Length: 5")).startsWith("HTTP/1.1 403");
  }

  // Only the headers leave: an answer proves that the server did not wait for the body.
  private String raw(String path,String length) throws Exception {
    try(var socket=new Socket("127.0.0.1",port)){
      socket.setSoTimeout(5000);
      socket.getOutputStream().write(("POST "+path+" HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\n"
          +length+"\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
      var out=new StringBuilder();
      var in=new InputStreamReader(socket.getInputStream(),StandardCharsets.UTF_8);
      try{for(int c=in.read();c>=0 && out.length()<4000;c=in.read())out.append((char)c);}
      catch(SocketTimeoutException ended){}
      return out.toString();
    }
  }
}
