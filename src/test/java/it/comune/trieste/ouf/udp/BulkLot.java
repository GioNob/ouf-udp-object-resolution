package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotBulkContractTest.*;
import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Consumer;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.server.ResponseStatusException;

/** The single deliveries of a test lot, rewritten as original, manifest and groups as Ingestion will send them. */
final class BulkLot {
  final LotRuntimeTest runtime;
  final ObjectNode outcome;
  final List<ObjectNode> messages=new ArrayList<>();
  private final Map<Long,String> records=new HashMap<>();
  private final Map<Long,long[]> ranges=new HashMap<>();
  private final List<LotBulk.Original> parts=new ArrayList<>();
  private final List<byte[]> contents=new ArrayList<>();
  private final List<String> media=new ArrayList<>();
  private final Set<String> shared=new TreeSet<>(List.of("ingestionRunId","contractRefs","dataAccessLabels"));
  final boolean csv;

  record Answer(int status,JsonNode body){
    String code(){return body==null?null:body.path("code").textValue();}
    @Override public String toString(){return status+" "+body;}
  }

  static BulkLot csv(CsvLotFixture csv){
    var lot=new BulkLot(csv.runtime,csv.outcome.deepCopy(),csv.deliveries,true);
    for(int n=0;n<csv.rows.size();n++)lot.records.put((long)n,canonical(csv.rows.get(n)));
    lot.original(canonical(csv.rows),"text/csv");
    lot.refresh();
    return lot;
  }

  /** @param pages the ordinals of the records in each page */
  static BulkLot api(LotRuntimeTest runtime,ObjectNode outcome,List<ObjectNode> deliveries,List<List<Long>> pages){
    var lot=new BulkLot(runtime,outcome,deliveries,false);
    for(var d:lot.messages){
      var raw=runtime.nativeIntake.sourceRaw(LotIntake.map(d.get("payload")),LotIntake.map(d.at("/payload/sourceIdentity")));
      lot.records.put(d.at("/payload/lotOccurrence/ordinal").longValue(),
          new String(runtime.lake.readSourceRaw(raw,null),StandardCharsets.UTF_8));
    }
    for(var page:pages){
      var text=new StringBuilder("{\"items\":[");
      for(long n:page){
        if(text.charAt(text.length()-1)!='[')text.append(',');
        int from=text.toString().getBytes(StandardCharsets.UTF_8).length;
        text.append(lot.records.get(n));
        lot.ranges.put(n,new long[]{lot.parts.size(),from,text.toString().getBytes(StandardCharsets.UTF_8).length});
      }
      lot.original(text.append("]}").toString(),"application/json");
    }
    lot.refresh();
    return lot;
  }

  private BulkLot(LotRuntimeTest runtime,ObjectNode outcome,List<ObjectNode> deliveries,boolean csv){
    this.runtime=runtime;
    this.outcome=outcome;
    this.csv=csv;
    deliveries.forEach(d->messages.add(d.deepCopy()));
  }

  private void original(String content,String media){
    contents.add(content.getBytes(StandardCharsets.UTF_8));
    this.media.add(media);
    int part=contents.size();
    var receipt=receive(originals(runtime),part);
    parts.add(new LotBulk.Original(part,receipt.lake(),RuntimeLakeApi.hash(contents.getLast()),contents.getLast().length));
  }

  /** The delivery of one part. The same call again is what a sender does after a stop. */
  LakeOriginals.Receipt receive(LakeOriginals originals,int part){
    var bytes=contents.get(part-1);
    return originals.receive(new LakeOriginals.Part(TENANT,str(lot().get("scope"),"sourceId"),str(lot(),"ingestionRunId"),part,RuntimeLakeApi.hash(bytes),bytes.length,
        media.get(part-1)),new java.io.ByteArrayInputStream(bytes),originals.runs!=null,()->{});
  }

  private static final LakeOriginalsTest.Deposit DEPOSIT=new LakeOriginalsTest.Deposit();

  /** The service of the route, on the catalogue of the test and with a deposit in memory. */
  @SuppressWarnings("unchecked") static LakeOriginals originals(LotRuntimeTest runtime){
    var provider=(org.springframework.beans.factory.ObjectProvider<LakeObjectStoragePort>)org.mockito.Mockito.mock(
        org.springframework.beans.factory.ObjectProvider.class);
    org.mockito.Mockito.when(provider.getIfAvailable()).thenReturn(DEPOSIT);
    var service=new LakeOriginals(runtime.db,runtime.tx,runtime.catalog,provider,365,"AUDIT",60);
    service.runs=runtime.intake.runs;
    return service;
  }

  /** Some fixtures approve a file whose bytes nobody has. The catalogue gets its rows, without content. */
  void certified(String fileHash){
    var id=UUID.randomUUID();
    var from=parts.getFirst();
    runtime.db.sql("""
        insert into ouf_udp.lake_object select (jsonb_populate_record(l,jsonb_build_object('lake_object_id',:id,'content_hash',:hash,
          'copy_no',(select count(*) from ouf_udp.lake_object where content_hash=:hash)))).*
        from ouf_udp.lake_object l where lake_object_id=cast(:from as uuid)
        """).param("id",id.toString()).param("hash",fileHash).param("from",from.lake().toString()).update();
    runtime.db.sql("update ouf_udp.lake_original set state='ABANDONED' where lake_object_id=:id and run_id=cast(:run as uuid)")
        .param("id",from.lake()).param("run",str(lot(),"ingestionRunId")).update();
    runtime.db.sql("""
        insert into ouf_udp.lake_original(id,tenant_id,source_id,run_id,part,content_hash,size_bytes,media_type,lake_object_id,state)
        select cast(:id as uuid),tenant_id,source_id,run_id,part,:hash,size_bytes,media_type,cast(:id as uuid),'STORED'
        from ouf_udp.lake_original where lake_object_id=:from and run_id=cast(:run as uuid)
        """).param("id",id.toString()).param("hash",fileHash).param("from",from.lake()).param("run",str(lot(),"ingestionRunId")).update();
    parts.set(0,new LotBulk.Original(1,id,fileHash,from.bytes()));
    refresh();
  }

  JsonNode lot(){return outcome.get("lot");}
  String id(){return LotIntake.Scope.of(lot()).id();}
  List<LotBulk.Original> parts(){return parts;}

  /** Recomputes every hash after a change of the messages. */
  void refresh(){
    var items=new TreeMap<String,JsonNode>();
    for(var message:messages){
      var payload=(ObjectNode)message.get("payload");
      var item=(ObjectNode)message.get("item");
      payload.put("rawObjectRef",parts.get(part(payload.at("/lotOccurrence/ordinal").longValue())-1).ref());
      item.put("payloadHash",hash(payload));
      items.put(str(item,"handoffId"),item);
    }
    outcome.put("handoffCount",messages.size()).put("handoffsHash",hash(items.values()));
    outcome.put("outcomeHash",unsigned(outcome,"outcomeHash"));
  }

  private int part(long ordinal){return ranges.containsKey(ordinal)?(int)ranges.get(ordinal)[0]+1:1;}

  List<ObjectNode> groups(int size){
    var result=new ArrayList<ObjectNode>();
    // The contract keeps the withdrawals in groups of their own.
    for(boolean upsert:List.of(true,false)){
      var some=messages.stream().filter(m->"UPSERT".equals(m.at("/payload/operation").textValue())==upsert).toList();
      for(int i=0;i<some.size();i+=size)result.add(group(some.subList(i,Math.min(some.size(),i+size))));
    }
    return result;
  }

  ObjectNode group(List<ObjectNode> list){
    var group=LotBulkContractTest.group(lot(),list,shared,this::key,records::get,this::part);
    for(var row:group.get("rows")){
      var range=ranges.get(row.get("ordinal").longValue());
      if(range!=null)((ObjectNode)row).putArray("bytes").add(range[1]).add(range[2]);
    }
    return group;
  }

  private String key(JsonNode message){
    return csv?"handoff:"+message.at("/item/sourceObjectId").textValue().substring(7):message.at("/item/handoffId").textValue();
  }

  ObjectNode manifest(boolean complete,List<ObjectNode> groups){return manifest(complete,groups,parts.size());}

  ObjectNode manifest(boolean complete,List<ObjectNode> groups,int originals){
    var m=JSON.createObjectNode().put("contract","ouf.lot-manifest.v1").put("final",complete);
    m.set("lot",lot());
    if(complete)m.set("outcomeHash",outcome.get("outcomeHash"));
    if(csv)m.put("fileHash",parts.getFirst().hash());
    m.set("common",((ObjectNode)messages.getFirst().get("payload")).deepCopy().retain(shared));
    var list=m.putArray("originals");
    for(int n=0;n<originals;n++)list.addObject().put("part",n+1).put("ref",parts.get(n).ref())
        .put("contentHash",parts.get(n).hash()).put("bytes",parts.get(n).bytes());
    var declared=m.putArray("groups");
    for(var g:groups){
      boolean exclusive=!"UPSERT".equals(g.at("/elements/0/payload/operation").textValue());
      var d=LotBulkContractTest.declared(g,exclusive);
      declared.addObject().put("itemsHash",d.itemsHash()).put("elements",d.elements()).put("firstRow",d.first())
          .put("lastRow",d.last()).put("mode",exclusive?"EXCLUSIVE":"SHARED");
    }
    return m;
  }

  MockHttpServletRequest request(String route,JsonNode body){
    return LotBulkContractTest.request(route,str(lot().get("scope"),"sourceId"),str(lot(),"ingestionRunId"),body);
  }

  Answer announce(LotGroupApi api,JsonNode manifest){return send(()->api.manifest(request(LotBulk.MANIFESTS,manifest)));}
  Answer send(LotGroupApi api,JsonNode group){return send(()->api.group(request(LotBulk.GROUPS,group)));}

  /** What the sender sees. The mapping of exceptions to statuses has its own test through the servlet. */
  static Answer send(java.util.concurrent.Callable<ResponseEntity<?>> call){
    try{
      var response=call.call();
      return new Answer(response.getStatusCode().value(),response.getBody()==null?null:JSON.valueToTree(response.getBody()));
    }catch(LotBulk.Refused refused){return answer(refused.status,refused.code);
    }catch(ResponseStatusException refused){return answer(refused.getStatusCode().value(),refused.getReason());
    }catch(IllegalArgumentException | FrozenContractValidator.ContractViolation invalid){return answer(422,"UDP_LOT_INVALID");
    }catch(RuntimeException failure){
      if(LotDatabaseFailure.transientDatabase(failure))return answer(503,null);
      throw failure;
    }catch(Exception failure){throw new AssertionError(failure);}
  }
  private static Answer answer(int status,String code){return new Answer(status,JSON.createObjectNode().put("code",code));}

  /** A client that lets a test stop, or fail, before a chosen statement. */
  static JdbcClient tapped(JdbcClient db,Consumer<String> before){
    return (JdbcClient)java.lang.reflect.Proxy.newProxyInstance(BulkLot.class.getClassLoader(),new Class<?>[]{JdbcClient.class},
        (proxy,method,args)->{
          if("sql".equals(method.getName()))before.accept((String)args[0]);
          try{return method.invoke(db,args);}
          catch(java.lang.reflect.InvocationTargetException failure){throw failure.getCause();}
        });
  }
}
