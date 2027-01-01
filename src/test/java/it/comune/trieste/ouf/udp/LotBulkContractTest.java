package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.function.LongFunction;
import java.util.stream.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.mock.web.MockHttpServletRequest;

/** The shared vectors and the lots of the agreement between the modules, read by the code that serves the routes. */
class LotBulkContractTest {
  static final Path PACK=Path.of("contracts/ouf.lot-bulk.v1");
  private static final List<String> COMMON=List.of("ingestionRunId","publicationRef","acquiredAt","contractRefs","dataAccessLabels");
  private final LotBulk bulk=new LotBulk(new FrozenContractValidator(JSON));

  static JsonNode load(Path file)throws Exception{return JSON.readTree(Files.readAllBytes(file));}
  static String canonical(JsonNode n){
    var out=new StringBuilder();
    ApiObservation.appendCanonical(n,out);
    return out.toString();
  }
  static String sha(byte[] bytes){return RuntimeLakeApi.hash(bytes);}
  static String sha(String text){return sha(text.getBytes(StandardCharsets.UTF_8));}
  static String hashItems(JsonNode elements){
    var items=new ArrayList<JsonNode>();
    elements.forEach(e->items.add(e.get("item")));
    items.sort(Comparator.comparing(i->str(i,"handoffId")));
    return hash(items);
  }

  /** A request with coherent headers: the caller may then change them one by one. */
  static MockHttpServletRequest request(String path,String source,String run,JsonNode body){
    byte[] bytes=canonical(body).getBytes(StandardCharsets.UTF_8);
    var request=new MockHttpServletRequest("POST",path);
    request.setContent(bytes);
    request.setContentType("application/json");
    request.addHeader("Content-Length",Integer.toString(bytes.length));
    request.addHeader("X-OUF-Source-Id",source);
    request.addHeader("X-OUF-Run-Id",run);
    request.addHeader("X-OUF-Content-Hash",sha(bytes));
    request.addHeader("Idempotency-Key",path.equals(LotBulk.GROUPS)?"group:"+body.path("itemsHash").asText():"manifest:"+sha(bytes));
    return request;
  }

  /** Splits single deliveries into one group, as the sender does. */
  static ObjectNode group(JsonNode lot,List<? extends JsonNode> messages,Set<String> common,java.util.function.Function<JsonNode,String> key,
                          LongFunction<String> records,LongFunction<Integer> parts){
    var group=JSON.createObjectNode().put("contract","ouf.lot-handoff-group.v1").put("lotId",str(lot,"lotId"));
    var rows=group.putArray("rows");
    var elements=group.putArray("elements");
    var seen=new HashSet<Long>();
    for(var message:messages){
      ObjectNode payload=message.get("payload").deepCopy();
      payload.remove(common);
      payload.remove("rawObjectRef");
      long ordinal=payload.at("/lotOccurrence/ordinal").longValue();
      if(seen.add(ordinal))rows.addObject().put("ordinal",ordinal).put("group",payload.at("/lotOccurrence/group").textValue())
          .put("part",parts.apply(ordinal)).put("recordHash",sha(records.apply(ordinal))).put("record",records.apply(ordinal));
      var element=elements.addObject().put("row",ordinal).put("idempotencyKey",key.apply(message));
      element.set("item",message.get("item"));
      element.set("payload",payload);
    }
    return group.put("itemsHash",hashItems(elements));
  }

  static LotBulk.Declared declared(JsonNode group,boolean exclusive){
    var rows=new TreeSet<Long>();
    group.get("rows").forEach(r->rows.add(r.get("ordinal").longValue()));
    return new LotBulk.Declared(str(group,"itemsHash"),group.get("elements").size(),rows.first(),rows.last(),exclusive);
  }

  static Stream<String> lots()throws Exception{return CsvAgreementV3Test.cases();}

  /** Real lots: what comes out of the group is byte for byte what the single delivery carries. */
  @ParameterizedTest @MethodSource("lots")
  void theRebuiltPayloadIsTheSingleOne(String name)throws Exception{
    var run=load(CsvAgreementV3Test.ROOT.resolve("lots/"+name+".json"));
    var candidate=load(CsvAgreementV3Test.ROOT.resolve(name+".json")).get("candidate");
    var lot=run.get("lot");
    var hashes=candidate.at("/asset/rowHashes");
    LongFunction<String> records=n->canonical(run.get("rows").get((int)n));
    // Unchanged messages first, one reference at a time. Then all of them with the reference of the single original.
    var singles=new ArrayList<ObjectNode>();
    for(var message:run.get("handoffs")){
      rebuilt(lot,List.of(message),records,hashes);
      ObjectNode moved=message.deepCopy();
      ((ObjectNode)moved.get("payload")).put("rawObjectRef","lake://30000000-0000-4000-8000-000000000001");
      ((ObjectNode)moved.get("item")).put("payloadHash",hash(moved.get("payload")));
      singles.add(moved);
    }
    rebuilt(lot,singles,records,hashes);
  }

  private void rebuilt(JsonNode lot,List<? extends JsonNode> messages,LongFunction<String> records,JsonNode hashes)throws Exception{
    var first=messages.getFirst().get("payload");
    ObjectNode common=first.deepCopy();
    common.retain(COMMON);
    var body=group(lot,messages,new HashSet<>(COMMON),m->"handoff:"+m.at("/item/sourceObjectId").textValue().substring(7),records,n->1);
    var request=request(LotBulk.GROUPS,str(lot.get("scope"),"sourceId"),str(lot,"ingestionRunId"),body);
    byte[] bytes=LotBulk.body(request,LotBulk.GROUP_BYTES);
    var group=bulk.group(bytes,LotBulk.headers(request,bytes));
    var original=new LotBulk.Original(1,UUID.fromString(str(first,"rawObjectRef").substring(7)),hash("file"),1);
    var elements=LotBulk.rebuild(group,declared(body,false),common,Map.of(1,original),n->hashes.get((int)n).textValue());
    assertThat(elements).hasSameSizeAs(messages);
    for(int i=0;i<messages.size();i++){
      var element=elements.get(i);
      var payload=messages.get(i).get("payload");
      assertThat(canonical(element.payload()).getBytes(StandardCharsets.UTF_8))
          .isEqualTo(canonical(payload).getBytes(StandardCharsets.UTF_8));
      assertThat(hash(element.payload())).isEqualTo(messages.get(i).at("/item/payloadHash").textValue());
      assertThat(element.payloadText()).isEqualTo(canonical(payload));
      assertThat(element.itemText()).isEqualTo(canonical(messages.get(i).get("item")));
    }
  }

  private LotBulk.Manifest manifest(JsonNode call,JsonNode base){
    var request=request(call);
    byte[] body=LotBulk.body(request,LotBulk.MANIFEST_BYTES);
    var m=bulk.manifest(body,LotBulk.headers(request,body));
    LotBulk.mode(m,"CSV".equals(str(base,"mode")));
    if(m.complete())LotBulk.closes(m,base.get("outcome"));
    return m;
  }

  private List<LotBulk.Element> group(JsonNode call,LotBulk.Manifest m,JsonNode base){
    var request=request(call);
    byte[] body=LotBulk.body(request,LotBulk.GROUP_BYTES);
    var headers=LotBulk.headers(request,body);
    var g=bulk.group(body,headers);
    // The service finds the lot by its identifier: here it is the one of the manifest.
    LotBulk.belongs(m.lot(),headers);
    var declared=m.groups().stream().filter(d->d.itemsHash().equals(g.itemsHash())).findFirst()
        .orElseThrow(()->new LotBulk.Refused(409,"UDP_LOT_GROUP_UNKNOWN"));
    var hashes=base.path("rowHashes");
    return LotBulk.rebuild(g,declared,m.common(),m.originals().stream().collect(Collectors.toMap(LotBulk.Original::part,o->o)),
        hashes.isArray()?n->hashes.get((int)n).textValue():null);
  }

  private static MockHttpServletRequest request(JsonNode call){
    var request=new MockHttpServletRequest();
    request.setContent(canonical(call.get("body")).getBytes(StandardCharsets.UTF_8));
    call.get("headers").properties().forEach(h->{
      if(!h.getValue().isNull())request.addHeader(h.getKey(),h.getValue().textValue());
    });
    return request;
  }

  @ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(strings={"csv","api"})
  void sharedVectorsGiveTheSingleDeliveries(String name)throws Exception{
    var base=load(PACK.resolve("vectors/"+name+".json"));
    var contract=new LotContract(new FrozenContractValidator(JSON),true);
    contract.codes=new CodelistIndexCache("unused",false);
    contract.codes.v3Enabled=true;
    LotBulk.Manifest m=null;
    for(var call:base.get("manifests"))m=manifest(call,base);
    var expected=new TreeMap<String,JsonNode>();
    for(var single:base.get("singles")){
      var message=decode(str(single,"message").getBytes(StandardCharsets.UTF_8));
      assertThat(canonical(message)).isEqualTo(str(single,"message"));
      contract.envelope(message,true);
      expected.put(str(message.get("item"),"handoffId"),single);
    }
    for(boolean ranges:List.of(true,false))for(var call:base.get("groups")){
      ObjectNode changed=call.deepCopy();
      if(!ranges)changed.at("/body/rows").forEach(row->((ObjectNode)row).remove("bytes"));
      headers(changed,"GROUP");
      for(var element:group(changed,m,base)){
        var message=JSON.createObjectNode().put("contract","ouf.lot-handoff.v1");
        message.set("lot",m.lot());
        message.set("item",element.item());
        message.set("payload",element.payload());
        var single=expected.get(element.handoff());
        assertThat(canonical(message)).isEqualTo(str(single,"message"));
        assertThat(element.key()).isEqualTo(str(single,"idempotencyKey"));
        assertThat(element.row().from()!=null).isEqualTo(ranges);
      }
    }
  }

  private static void headers(ObjectNode call,String route){
    byte[] bytes=canonical(call.get("body")).getBytes(StandardCharsets.UTF_8);
    ((ObjectNode)call.get("headers")).put("Content-Length",Integer.toString(bytes.length)).put("X-OUF-Content-Hash",sha(bytes))
        .put("Idempotency-Key","GROUP".equals(route)?"group:"+call.at("/body/itemsHash").asText():"manifest:"+sha(bytes));
  }

  static Stream<Arguments> rejects()throws Exception{
    return StreamSupport.stream(load(PACK.resolve("vectors/reject.json")).spliterator(),false)
        .map(c->Arguments.of(Named.of(str(c,"name"),c)));
  }
  private interface Arguments extends org.junit.jupiter.params.provider.Arguments {
    static Arguments of(Object... values){return ()->values;}
  }

  @ParameterizedTest @MethodSource("rejects")
  void sharedRejectionsHaveTheSameCode(JsonNode c)throws Exception{
    var base=load(PACK.resolve("vectors/"+str(c,"base")+".json"));
    String route=str(c,"route");
    ObjectNode call=base.get("GROUP".equals(route)?"groups":"manifests").get(c.get("index").intValue()).deepCopy();
    var body=(ObjectNode)call.get("body");
    c.path("copy").properties().forEach(e->set(body,e.getKey(),body.at(e.getValue().textValue())));
    c.path("set").properties().forEach(e->set(body,e.getKey(),e.getValue()));
    for(var pointer:c.path("remove"))set(body,pointer.textValue(),null);
    for(var what:c.path("recompute")){
      if("itemsHash".equals(what.textValue()))body.put("itemsHash",hashItems(body.get("elements")));
      else for(var row:body.get("rows"))((ObjectNode)row).put("recordHash",sha(str(row,"record")));
    }
    headers(call,route);
    if(c.has("headers"))((ObjectNode)call.get("headers")).setAll((ObjectNode)c.get("headers"));
    var last=manifest(base.get("manifests").get(base.get("manifests").size()-1),base);
    assertThatThrownBy(()->{
      if("GROUP".equals(route))group(call,last,base);
      else manifest(call,base);
    }).isInstanceOfSatisfying(LotBulk.Refused.class,e->
        assertThat(e.status+" "+e.code).isEqualTo(c.get("status")+" "+str(c,"code")));
  }

  private static void set(JsonNode root,String pointer,JsonNode value){
    int cut=pointer.lastIndexOf('/');
    var parent=root.at(pointer.substring(0,cut));
    String key=pointer.substring(cut+1);
    if(parent instanceof ArrayNode array){
      if(value==null)array.remove(Integer.parseInt(key));
      else array.set(Integer.parseInt(key),value);
    }else if(value==null)((ObjectNode)parent).remove(key);
    else ((ObjectNode)parent).set(key,value);
  }

  @Test void theOrderOfItemsIsTheOneOfTheVector()throws Exception{
    var vector=load(PACK.resolve("vectors/ordering.json"));
    var sorted=new ArrayList<String>();
    vector.get("input").forEach(x->sorted.add(x.textValue()));
    Collections.sort(sorted);
    assertThat(JSON.<JsonNode>valueToTree(sorted)).isEqualTo(vector.get("sorted"));
  }

  @Test void theBodyStopsAtItsLimit(){
    var request=new MockHttpServletRequest();
    request.setContent(new byte[11]);
    request.addHeader("Content-Length","11");
    assertThatThrownBy(()->LotBulk.body(request,10)).isInstanceOfSatisfying(LotBulk.Refused.class,e->assertThat(e.status).isEqualTo(413));
    var lying=new MockHttpServletRequest(){
      @Override public long getContentLengthLong(){return 5;}
      @Override public int getContentLength(){return 5;}
    };
    lying.setContent(new byte[11]);
    lying.addHeader("Content-Length","5");
    assertThatThrownBy(()->LotBulk.body(lying,10)).isInstanceOfSatisfying(LotBulk.Refused.class,e->assertThat(e.status).isEqualTo(413));
  }
}
