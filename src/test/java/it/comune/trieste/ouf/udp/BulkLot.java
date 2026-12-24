package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotBulkContractTest.*;
import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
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
  private final List<LakeCatalogRepository.LakeObject> parts=new ArrayList<>();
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
    parts.add(runtime.lake.store(content.getBytes(StandardCharsets.UTF_8),TENANT,SOURCE,"original","RAW",media,"AUDIT",
        "RESTRICTED",OffsetDateTime.now().plusDays(365),UUID.randomUUID().toString()));
  }

  /** Some fixtures approve a file whose bytes nobody has. The catalogue gets its row, without content. */
  void certified(JdbcClient db,LakeCatalogRepository lake,String fileHash){
    var id=UUID.randomUUID();
    db.sql("""
        insert into ouf_udp.lake_object select (jsonb_populate_record(l,jsonb_build_object('lake_object_id',:id,'type_code',:id,
          'content_hash',:hash))).*
        from ouf_udp.lake_object l where lake_object_id=cast(:from as uuid)
        """).param("id",id.toString()).param("hash",fileHash).param("from",parts.getFirst().id().toString()).update();
    parts.set(0,lake.get(id));
    refresh();
  }

  JsonNode lot(){return outcome.get("lot");}
  String id(){return LotIntake.Scope.of(lot()).id();}
  List<LakeCatalogRepository.LakeObject> parts(){return parts;}

  /** Recomputes every hash after a change of the messages. */
  void refresh(){
    var items=new TreeMap<String,JsonNode>();
    for(var message:messages){
      var payload=(ObjectNode)message.get("payload");
      var item=(ObjectNode)message.get("item");
      payload.put("rawObjectRef","lake://"+parts.get(part(payload.at("/lotOccurrence/ordinal").longValue())-1).id());
      item.put("payloadHash",hash(payload));
      items.put(str(item,"handoffId"),item);
    }
    outcome.put("handoffCount",messages.size()).put("handoffsHash",hash(items.values()));
    outcome.put("outcomeHash",unsigned(outcome,"outcomeHash"));
  }

  private int part(long ordinal){return ranges.containsKey(ordinal)?(int)ranges.get(ordinal)[0]+1:1;}

  List<ObjectNode> groups(int size){
    var result=new ArrayList<ObjectNode>();
    for(int i=0;i<messages.size();i+=size)result.add(group(messages.subList(i,Math.min(messages.size(),i+size))));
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
    for(int n=0;n<originals;n++)list.addObject().put("part",n+1).put("ref","lake://"+parts.get(n).id())
        .put("contentHash",parts.get(n).hash()).put("bytes",parts.get(n).size());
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
