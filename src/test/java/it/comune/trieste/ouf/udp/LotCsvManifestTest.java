package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

/** Exercise the HTTP decision offline with a synthetic installed CSV and a recorded outcome. */
class LotCsvManifestTest {
  @ParameterizedTest
  @CsvSource({"COMPLETE,0,3","COMPLETE,1,3","COMPLETE,2,3","BLOCKED,0,3","BLOCKED,1,3","BLOCKED,2,3","BLOCKED,0,1"})
  void noDurableReceiptForUnprovenItem(String status,int index,int count) throws Exception {
    var runtime=new LotRuntimeTest();
    runtime.contract=new LotContract(new FrozenContractValidator(JSON));
    runtime.owner=mock(PublishedRuntimeConfiguration.class);
    runtime.lake=mock(LakeLifecycleService.class);
    var raw=mock(LakeCatalogRepository.LakeObject.class);
    when(raw.accessLabel()).thenReturn("OPEN");
    when(raw.id()).thenReturn(UUID.randomUUID());
    when(runtime.lake.store(any(),anyString(),anyString(),anyString(),eq("RAW"),eq("application/json"),
        eq("AUDIT"),eq("OPEN"),any(),anyString())).thenReturn(raw);
    var csv=new CsvLotFixture(runtime,"partition",true);
    LotCompatibility.verifyCandidate(csv.candidate,runtime.contract);
    LotOccurrence.verifyProfile(csv.candidate.at("/evidence/model/source"),10000);
    csv.prepare(1,null);
    var event=(count==1?csv.firstRowOutcome():csv.outcome).put("status",status);
    if(status.equals("BLOCKED"))event.putArray("blocks").addObject().put("code","QUALITY_FAILED").put("evidenceRef","trace");
    event.put("outcomeHash",unsigned(event,"outcomeHash"));
    runtime.contract.envelope(event,false);
    report(csv.mapping,event);
    LotOccurrence.verifyOutcome(csv.mapping,csv.asset.get("rowGroups"),event);
    var service=mock(HandoffIntakeService.class);
    when(service.sourceRaw(any(),any())).thenReturn(raw);
    var tx=mock(TransactionTemplate.class);
    when(tx.execute(any())).thenAnswer(call->call.<TransactionCallback<?>>getArgument(0).doInTransaction(null));
    var db=mock(JdbcClient.class);
    var pending=new HashMap<String,String>();
    var accepted=new HashMap<String,Map<String,Object>>();
    var candidate=new HashMap<String,Object>();
    candidate.put("lot",event.get("lot").toString());
    candidate.put("outcome",event.toString());
    candidate.put("state",status.equals("BLOCKED")?"HELD":"WAITING");
    candidate.put("accepted",0);
    when(db.sql(anyString())).thenAnswer(call->{
      String sql=call.getArgument(0);
      var statement=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
      var args=new HashMap<String,Object>();
      when(statement.param(anyString(),any())).thenAnswer(p->{
        args.put(p.getArgument(0),p.getArgument(1));
        return statement;
      });
      when(statement.update()).thenAnswer(update->{
        if(sql.startsWith("insert into ouf_udp.lot_csv_manifest")){
          var item=(String)args.get("item");
          return item.equals(pending.put((String)args.get("occ"),item))?0:1;
        }
        if(sql.startsWith("delete from ouf_udp.lot_csv_manifest"))pending.clear();
        if(sql.startsWith("insert into ouf_udp.lot_delivery")){
          accepted.put((String)args.get("h"),Map.of("candidate_id",args.get("id"),"item",args.get("item"),
              "payload",args.get("payload"),"receipt",args.get("r"),"idempotency_key",args.get("original"),
              "raw_id",args.get("raw"),"occurrence_key",args.get("occ"),"root_id",args.get("root"),"row_ref",args.get("row")));
        }
        return 1;
      });
      var result=mock(JdbcClient.ResultQuerySpec.class);
      when(statement.query()).thenReturn(result);
      var strings=mock(JdbcClient.MappedQuerySpec.class);
      when(statement.query(String.class)).thenReturn(strings);
      if(sql.contains("p.bundle::text"))
        when(result.listOfRows()).thenReturn(List.of(Map.of("version","1","bundle",csv.mapping.toString())));
      if(sql.contains("from ouf_udp.lot_csv_manifest"))
        when(strings.optional()).thenAnswer(x->Optional.ofNullable(pending.get(args.get("occ"))));
      var bool=mock(JdbcClient.MappedQuerySpec.class);
      when(statement.query(Boolean.class)).thenReturn(bool);
      when(bool.single()).thenReturn(!sql.contains("sourceBinding") && !sql.contains("from ouf_udp.lot_delivery"));
      var integers=mock(JdbcClient.MappedQuerySpec.class);
      when(statement.query(Integer.class)).thenReturn(integers);
      when(integers.single()).thenReturn(pending.size());
      if(sql.contains("returning accepted"))when(result.listOfRows()).thenAnswer(x->{
        candidate.put("accepted",accepted.size());
        candidate.put("csv_manifest_verified",args.get("verified"));
        return List.of(candidate);
      });
      if(sql.contains("from ouf_udp.lot_candidate"))
        when(result.listOfRows()).thenReturn(List.of(candidate));
      if(sql.contains("from ouf_udp.lot_delivery") && sql.contains("where handoff_id=:h"))
        when(result.listOfRows()).thenAnswer(x->Optional.ofNullable(accepted.get(args.get("h"))).stream().toList());
      var items=new ArrayList<String>();
      if(sql.contains("union all"))items.addAll(pending.values());
      accepted.values().forEach(row->items.add((String)row.get("item")));
      when(strings.list()).thenReturn(items);
      return statement;
    });
    var auth=mock(RuntimeIntakeAuthorization.class);
    when(auth.require(any(),anyString(),anyString(),anyString())).thenReturn(LotRuntimeTest.TENANT);
    class Sender {
      org.springframework.http.ResponseEntity<?> send(JsonNode d) throws Exception {
        when(service.lotRaw(raw,null)).thenReturn(csv.rows.get(d.at("/payload/lotOccurrence/ordinal").asInt()));
        var intake=new LotIntake(db,tx,service,runtime.contract);
        intake.head=mock(LotHead.class);
        var request=new MockHttpServletRequest();
        request.addHeader("X-OUF-File-Hash",str(csv.asset,"fileHash"));
        request.addHeader("Idempotency-Key","handoff:"+d.at("/item/sourceObjectId").asText().substring(7));
        return new LotApi(auth,intake,runtime.contract).handoff(JSON.writeValueAsBytes(d),request);
      }
    }
    var sender=new Sender();
    for(int n=0;n<count;n++){
      var response=sender.send(n==index?csv.altered(n):csv.deliveries.get(n));
      assertThat(response.getStatusCode().value()).isEqualTo(count==1?409:202);
      if(count>1)assertThat(response.getBody()).isNull();
    }
    assertThat(pending).isEmpty();
    verify(service,never()).retainEvidenceRaw(any(),any());
    verify(db,never()).sql(contains("insert into ouf_udp.lot_delivery"));
    for(var d:csv.deliveries.subList(0,count-1))assertThat(sender.send(d).getStatusCode().value()).isEqualTo(202);
    for(int n:count==1?List.of(0):List.of(2,0,1)){
      var original=csv.deliveries.get(n);
      var response=sender.send(original);
      assertThat(response.getStatusCode().value()).isEqualTo(201);
      JsonNode receipt=JSON.valueToTree(response.getBody());
      assertThat(receipt.path("durable").asBoolean()).isTrue();
      assertThat(receipt.path("duplicate").asBoolean()).isFalse();
      var replay=sender.send(original);
      assertThat(replay.getBody()).isEqualTo(Map.of("receiptRef",str(receipt,"receiptRef"),"durable",true,"duplicate",true));
    }
    assertThat(pending).isEmpty();
    assertThat(accepted).hasSize(count);
    verify(service,times(count)).retainEvidenceRaw(any(),any());
  }
}
