package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.transaction.support.TransactionTemplate;

class LotCsvVersionApiTest extends LotPostgresContext {
  @Autowired JdbcTemplate db;
  @Autowired JdbcClient client;
  @Autowired TransactionTemplate tx;
  @Autowired FrozenContractValidator validator;
  @Autowired org.springframework.context.ApplicationContext context;

  private static MockHttpServletRequest request(String body){
    var r=new MockHttpServletRequest();
    r.setContent(body.getBytes(StandardCharsets.UTF_8));
    return r;
  }

  @Test void disabledAndFailClosed() throws Exception {
    assertTrue(context.getBeansOfType(CsvVersionApi.class).isEmpty());
    assertTrue(context.getBeansOfType(CsvComparison.class).isEmpty());
    var auth=mock(RuntimeIntakeAuthorization.class);
    var service=new CsvComparison(db,tx,validator,Instant::now,UUID::randomUUID,10000);
    var api=new CsvVersionApi(auth,service,client);
    var duplicate=request("{\"comparisonRef\":0,\"comparisonRef\":1}");
    assertEquals(422,api.receive("lookup",duplicate).getStatusCode().value());
    verify(auth).admitMapping(duplicate);
    var bad=request("{}");
    assertEquals(422,api.receive("lists",bad).getStatusCode().value());
    verify(auth).admitIngestion(bad,"udp.candidate.write");
    JsonNode sample;
    try(var in=getClass().getResourceAsStream("/csv-version.json")){sample=JSON.readTree(in).at("/0/start");}
    String tenant=str(sample,"tenant"),source=str(sample,"sourceId"),practice=str(sample,"practiceRef");
    when(auth.require(any(),eq(LotCompatibility.CHECK),eq(source),eq(practice)))
        .thenReturn("unrelated").thenThrow(PublicationAccessFailure.network()).thenReturn(tenant);
    db.execute("truncate ouf_udp.csv_source cascade");
    assertEquals(403,api.receive("start",request(sample.toString())).getStatusCode().value());
    var wait=api.receive("start",request(sample.toString()));
    assertEquals(503,wait.getStatusCode().value());
    assertEquals("5",wait.getHeaders().getFirst(HttpHeaders.RETRY_AFTER));
    assertEquals(0,db.queryForObject("select count(*) from ouf_udp.csv_comparison",Integer.class));
    var opened=api.receive("start",request(sample.toString()));
    assertEquals(200,opened.getStatusCode().value());
    assertEquals("no-store",opened.getHeaders().getCacheControl());
    assertEquals("RECEIVING",((JsonNode)opened.getBody()).path("state").asText());
  }
}
