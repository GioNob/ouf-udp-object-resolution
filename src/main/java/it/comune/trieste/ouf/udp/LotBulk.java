package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.*;
import java.util.function.LongFunction;

/** ouf.lot-bulk.v1: messages, limits and hashes. No database and no permission here. */
final class LotBulk {
  static final String MANIFESTS="/api/internal/v1/udp/lot-manifests";
  static final String GROUPS="/api/internal/v1/udp/lot-handoff-groups";
  static final int MANIFEST_BYTES=2*1024*1024;
  static final int GROUP_BYTES=8*1024*1024;
  // Version of the checks passed on receipt. A publication by other rules verifies everything again.
  static final String RULES="1";
  static final String CONFLICT="UDP_LOT_CONFLICT";
  private static final String INVALID="UDP_LOT_INVALID",HASH="UDP_LOT_HASH_MISMATCH",SCOPE="UDP_LOT_SCOPE_MISMATCH",
      HEADER="UDP_LOT_HEADER_INVALID";

  /** The whole message is refused and nothing is written. It says nothing about a single element. */
  static final class Refused extends RuntimeException {
    final int status;
    final String code;
    Refused(int status,String code){
      super(code,null,false,false);
      this.status=status;
      this.code=code;
    }
  }

  record Headers(String source,String run,String hash,String key){}
  record Original(int part,UUID lake,String hash,long bytes){
    String ref(){return "lake://"+lake;}
  }
  record Declared(String itemsHash,int elements,long first,long last,boolean exclusive){}
  record Manifest(JsonNode lot,String outcomeHash,String fileHash,ObjectNode common,List<Original> originals,
                  List<Declared> groups,String hash){
    boolean complete(){return outcomeHash!=null;}
  }
  record Row(long ordinal,String group,int part,Long from,Long until,String hash,String text){}
  /** @param items the canonical text of each item, by handoff */
  record Group(String lotId,String itemsHash,Map<Long,Row> rows,List<JsonNode> elements,Map<String,String> items){}
  /** The two texts are the canonical ones under the hashes: what is stored is what was verified, serialized once. */
  record Element(Row row,JsonNode record,String key,JsonNode item,JsonNode payload,String itemText,String payloadText){
    String handoff(){return item.get("handoffId").textValue();}
  }

  private final SchemaRules manifest,group;

  LotBulk(FrozenContractValidator validator){
    manifest=validator.document(schema("ouf.lot-manifest.v1.schema.json"));
    group=validator.document(schema("ouf.lot-handoff-group.v1.schema.json"));
  }

  private static JsonNode schema(String name){
    try(var in=LotBulk.class.getResourceAsStream("/contracts/ouf.lot-bulk.v1/"+name)){
      return JSON.readTree(Objects.requireNonNull(in));
    }catch(IOException missing){throw new IllegalStateException("UDP_CONTRACT_SCHEMA_UNAVAILABLE",missing);}
  }

  static void need(boolean ok,String code){
    if(!ok)throw new Refused(422,code);
  }

  /** The body is read only here, within its limit. */
  static byte[] body(HttpServletRequest request,int limit){
    if(request.getHeader("Content-Length")==null)throw new Refused(411,"UDP_LOT_LENGTH_REQUIRED");
    if(request.getContentLengthLong()>limit)throw large();
    try{
      byte[] body=request.getInputStream().readNBytes(limit+1);
      if(body.length>limit)throw large();
      // The connection ended early: the sender repeats, and what arrived is not a message.
      if(body.length<request.getContentLengthLong())throw PublicationAccessFailure.network();
      return body;
    }catch(IOException lost){throw PublicationAccessFailure.network();}
  }
  private static Refused large(){return new Refused(413,"UDP_LOT_TOO_LARGE");}

  static Headers headers(HttpServletRequest request,byte[] body){
    var values=new ArrayList<String>();
    for(String name:List.of("X-OUF-Source-Id","X-OUF-Run-Id","X-OUF-Content-Hash","Idempotency-Key")){
      var found=Collections.list(request.getHeaders(name));
      if(found.size()!=1 || found.getFirst().isBlank())throw new Refused(400,HEADER);
      values.add(found.getFirst());
    }
    var headers=new Headers(values.get(0),values.get(1),values.get(2),values.get(3));
    String type=request.getContentType();
    if(type==null || !type.matches("(?i)application/json(;\\s*charset=utf-8)?") || !headers.hash().matches("sha256:[0-9a-f]{64}"))
      throw new Refused(400,HEADER);
    need(RuntimeLakeApi.hash(body).equals(headers.hash()),HASH);
    return headers;
  }

  static void belongs(JsonNode lot,Headers headers){
    need(headers.source().equals(lot.at("/scope/sourceId").textValue())
        && headers.run().equals(lot.path("ingestionRunId").textValue()),SCOPE);
  }

  private JsonNode decoded(byte[] body,SchemaRules schema){
    try{
      var node=decode(body);
      schema.validate(node);
      return node;
    }catch(IllegalArgumentException | FrozenContractValidator.ContractViolation malformed){throw new Refused(422,INVALID);}
  }

  Manifest manifest(byte[] body,Headers headers){
    if(!headers.key().equals("manifest:"+headers.hash())){
      if(headers.key().matches("manifest:sha256:[0-9a-f]{64}"))throw new Refused(409,CONFLICT);
      throw new Refused(400,HEADER);
    }
    var m=decoded(body,manifest);
    var lot=m.get("lot");
    belongs(lot,headers);
    need(lot.get("ingestionRunId").equals(m.at("/common/ingestionRunId")),SCOPE);
    need(m.get("final").booleanValue()==m.has("outcomeHash"),INVALID);
    var originals=new ArrayList<Original>();
    for(var o:m.get("originals")){
      need(o.get("part").intValue()==originals.size()+1,INVALID);
      originals.add(new Original(o.get("part").intValue(),UUID.fromString(str(o,"ref").substring(7)),
          str(o,"contentHash"),o.get("bytes").longValue()));
    }
    var groups=new LinkedHashMap<String,Declared>();
    for(var g:m.get("groups")){
      var d=new Declared(str(g,"itemsHash"),g.get("elements").intValue(),g.get("firstRow").longValue(),
          g.get("lastRow").longValue(),"EXCLUSIVE".equals(str(g,"mode")));
      need(d.first()<=d.last() && groups.put(d.itemsHash(),d)==null,INVALID);
    }
    return new Manifest(lot,m.path("outcomeHash").textValue(),m.path("fileHash").textValue(),(ObjectNode)m.get("common"),
        List.copyOf(originals),List.copyOf(groups.values()),headers.hash());
  }

  /** A file is one original, complete from the start. An interface may add pages and withdraw objects. */
  static void mode(Manifest m,boolean csv){
    need(csv==(m.fileHash()!=null),INVALID);
    if(!csv)return;
    need(m.complete() && m.originals().size()==1 && m.groups().stream().noneMatch(Declared::exclusive),INVALID);
    need(m.fileHash().equals(m.originals().getFirst().hash()),HASH);
  }

  static void closes(Manifest m,JsonNode outcome){
    if(!m.outcomeHash().equals(str(outcome,"outcomeHash")))throw new Refused(409,CONFLICT);
    need(m.groups().stream().mapToLong(Declared::elements).sum()==outcome.get("handoffCount").longValue(),INVALID);
  }

  Group group(byte[] body,Headers headers){return group(body,headers,lot->false);}

  Group group(byte[] body,Headers headers,java.util.function.Predicate<String> issued){
    var g=decoded(body,group);
    String digest=str(g,"itemsHash");
    if(!headers.key().equals("group:"+digest)){
      if(headers.key().matches("group:sha256:[0-9a-f]{64}") && issued.test(str(g,"lotId")))throw new Refused(409,CONFLICT);
      throw new Refused(400,HEADER);
    }
    var items=new TreeMap<String,String>();
    var elements=new ArrayList<JsonNode>();
    for(var e:g.get("elements")){
      need(items.put(str(e.get("item"),"handoffId"),canonicalText(e.get("item")))==null,INVALID);
      elements.add(e);
    }
    need(HistoricalContractCatalog.hash("["+String.join(",",items.values())+"]").equals(digest),HASH);
    var rows=new TreeMap<Long,Row>();
    for(var r:g.get("rows")){
      var range=r.path("bytes");
      Long from=range.isArray()?range.get(0).longValue():null,until=range.isArray()?range.get(1).longValue():null;
      var row=new Row(r.get("ordinal").longValue(),str(r,"group"),r.get("part").intValue(),from,until,
          str(r,"recordHash"),r.get("record").textValue());
      need((from==null || from<=until) && rows.put(row.ordinal(),row)==null,INVALID);
    }
    return new Group(str(g,"lotId"),digest,rows,elements,items);
  }

  private static final ObjectReader RECORD=JSON.reader().with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

  private static void member(String name,JsonNode value,StringBuilder out){
    ApiObservation.appendString(name,out);
    ApiObservation.appendCanonical(value,out.append(':'));
  }

  /** Canonical text of common and own together. The members of common are written once for the whole group. */
  private static String canonical(Map<String,String> common,ObjectNode own){
    var names=new ArrayList<>(common.keySet());
    own.fieldNames().forEachRemaining(names::add);
    Collections.sort(names);
    var out=new StringBuilder(4096);
    for(String name:names){
      out.append(out.isEmpty()?'{':',');
      String written=common.get(name);
      if(written!=null)out.append(written);
      else member(name,own.get(name),out);
    }
    return out.append('}').toString();
  }

  /**
   * The content of the single delivery, byte for byte: common, element and reference of the part. The elements leave the
   * group: it can be rebuilt once.
   * @param attested hash of each row approved with the file, null when the source is an interface
   */
  static List<Element> rebuild(Group g,Declared declared,ObjectNode common,Map<Integer,Original> originals,LongFunction<String> attested){
    need(declared.elements()==g.elements().size(),INVALID);
    var records=new HashMap<Long,JsonNode>();
    for(var row:g.rows().values()){
      need(row.ordinal()>=declared.first() && row.ordinal()<=declared.last() && originals.containsKey(row.part()),INVALID);
      need(HistoricalContractCatalog.hash(row.text()).equals(row.hash())
          && (attested==null || row.hash().equals(attested.apply(row.ordinal()))),HASH);
      try{
        records.put(row.ordinal(),RECORD.readTree(row.text()));
      }catch(IOException malformed){throw new Refused(422,INVALID);}
    }
    var result=new ArrayList<Element>();
    var used=new HashSet<Long>();
    var shared=new HashMap<Integer,Map<String,String>>();
    for(var e:g.elements()){
      long ordinal=e.get("row").longValue();
      var row=g.rows().get(ordinal);
      need(row!=null,INVALID);
      used.add(ordinal);
      var own=(ObjectNode)e.get("payload");
      need(!own.has("rawObjectRef"),"UDP_LOT_KEY_REPEATED");
      common.fieldNames().forEachRemaining(key->need(!own.has(key),"UDP_LOT_KEY_REPEATED"));
      var payload=JSON.createObjectNode();
      payload.setAll(common);
      payload.setAll(own);
      payload.put("rawObjectRef",originals.get(row.part()).ref());
      var item=e.get("item");
      String text=canonical(shared.computeIfAbsent(row.part(),part->{
        var members=new HashMap<String,String>();
        var fixed=common.deepCopy().put("rawObjectRef",originals.get(part).ref());
        for(var m:fixed.properties()){
          var out=new StringBuilder();
          member(m.getKey(),m.getValue(),out);
          members.put(m.getKey(),out.toString());
        }
        return members;
      }),own);
      need(HistoricalContractCatalog.hash(text).equals(str(item,"payloadHash")),HASH);
      var at=payload.path("lotOccurrence");
      need(at.path("ordinal").isIntegralNumber() && at.get("ordinal").longValue()==ordinal
          && row.group().equals(at.path("group").textValue()),INVALID);
      need(declared.exclusive()!="UPSERT".equals(payload.path("operation").textValue()),INVALID);
      var record=records.get(ordinal);
      if(payload.has("apiObservation"))need(record instanceof ObjectNode original
          && ApiObservation.itemHash(original).equals(payload.at("/apiObservation/itemSha256").asText().replaceFirst("^sha256:","")),HASH);
      result.add(new Element(row,record,str(e,"idempotencyKey"),item,payload,g.items().get(str(item,"handoffId")),text));
    }
    need(used.size()==g.rows().size(),INVALID);
    // From here on each element is on its own: the message must not keep them all until the database has answered.
    g.elements().clear();
    return result;
  }
}
