package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.ReferenceWire.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.*;

/** One projection for discovery, admission, switching and reading. Only the first two
 * have a HUMAN viewer. The installer must also see incompatible/ambiguous evidence. */
record ReferenceKeys(ReferenceRules rules,LotServing lots,ServingAuthorizationContext viewer,PageCursor cursor) {
  record Key(String id,String type,String node,List<JsonNode> components,List<String> readers,List<String> modes){
    List<String> properties(){return components.stream().map(c->str(c,"property")).toList();}
    ObjectNode item(String source,String label){
      var item=JSON.createObjectNode().put("sourceId",source).put("type",type).put("label",label).put("keyId",id);
      item.set("components",JSON.valueToTree(components));
      return item;
    }
  }

  static String kind(String reader){
    String type=LotValues.keyType(reader);
    if(type==null || reader.startsWith("VALUE_MAP_"))return null;
    return switch(type){
      case "NUMBER" -> reader.startsWith("INTEGER_")?"INTEGER":"DECIMAL";
      case "INSTANT" -> "DATETIME";
      default -> type;
    };
  }

  static JsonNode material(JsonNode bundle,String node,String property){
    JsonNode found=null;
    for(var leaf:bundle.path("include")){
      var t=leaf.path("target");
      if(!node.equals(t.path("node").textValue()) || !property.equals(t.path("propertyIri").textValue()))continue;
      if(found!=null || !"INCLUDE".equals(leaf.path("action").textValue())
          || !Set.of("IDENTITY","PROPERTY").contains(t.path("role").asText())
          || leaf.has("constructor") || leaf.has("nativeList") || leaf.has("valueMapRef")
          || kind(leaf.path("reader").asText())==null)return null;
      found=leaf;
    }
    return found;
  }

  static String role(JsonNode plan,String node){
    if("record".equals(node))return plan.at("/groups/0/roleRef").textValue();
    for(var n:plan.path("nodes"))if(node.equals(n.path("node").textValue())
        && n.path("singlePerParent").asBoolean() && n.path("step").asInt()==1)
      return n.path("roleRef").textValue();
    return null;
  }

  static List<Key> keys(JsonNode bundle,JsonNode plan,JsonNode declaration){
    if(plan==null || !plan.path("groups").isArray() || plan.path("groups").isEmpty())return List.of();
    var keys=new LinkedHashMap<String,Key>();
    for(var g:plan.get("groups")){
      var parts=CsvIdentities.referenceFields(bundle,g);
      if(parts.isEmpty())continue;
      for(var group:bundle.path("groups"))if(group.path("id").equals(g.get("group"))){
        var refs=new ArrayList<String>();
        for(var part:g.get("key"))refs.add(part.path("componentRef").asText());
        add(keys,bundle,plan,"record",group.path("classIri").asText(),parts,refs,"identico");
      }
    }
    if(declaration!=null){
      var type=declaration.path("tipo").asText();
      for(var p:bundle.path("projections"))if(type.equals(p.path("classIri").textValue())){
        String node=p.path("node").asText();
        for(var entry:declaration.path("chiavi").properties()){
          var k=entry.getValue();
          if(!k.path("campi").isArray())continue;
          var parts=new ArrayList<JsonNode>();
          for(var iri:k.get("campi"))parts.add(material(bundle,node,iri.asText()));
          if(!parts.contains(null))add(keys,bundle,plan,node,type,parts,List.of(entry.getKey()),k.path("confronto").asText());
        }
      }
    }
    return List.copyOf(keys.values());
  }

  private static void add(Map<String,Key> keys,JsonNode bundle,JsonNode plan,String node,String type,
                          List<JsonNode> parts,List<String> refs,String mode){
    String role=role(plan,node);
    if(role==null || !role.matches(UUID_RE) || role.equals(new UUID(0,0).toString()) || parts.isEmpty() || parts.size()>16
        || !Set.of("identico","normalizzato","nome").contains(mode))return;
    if(!node.equals(node(bundle,type)))return;
    var components=new ArrayList<JsonNode>();
    var readers=new ArrayList<String>();
    var seen=new HashSet<String>();
    try{
      iri(JSON.getNodeFactory().textNode(type));
      for(var leaf:parts){
        String property=iri(leaf.at("/target/propertyIri"));
        if(!seen.add(property) || material(bundle,node,property)==null)return;
        String reader=str(leaf,"reader");
        readers.add(reader);
        components.add(JSON.createObjectNode().put("property",property).put("kind",kind(reader)));
      }
    }catch(ReferenceWire.Error | IllegalArgumentException invalid){return;}
    var modes=Collections.nCopies(parts.size(),mode);
    String id=hash(List.of(type,role,components,readers,refs,modes));
    keys.putIfAbsent(id,new Key(id,type,node,components,readers,modes));
  }

  static String node(JsonNode bundle,String type){
    String found=null;
    for(var p:bundle.path("projections"))if(type.equals(p.path("classIri").textValue())){
      if(found!=null)return null;
      found=p.path("node").textValue();
    }
    if(found==null)for(var g:bundle.path("groups"))
      if("INCLUDE".equals(g.path("action").asText()) && type.equals(g.path("classIri").textValue()))return "record";
    return found;
  }

  static final String FUTURE="FUTURE";

  record Offer(JsonNode item,String generation,String visibility){}
  ObjectNode read(JsonNode q){
    var visible=new ArrayList<Offer>();
    String source=q.path("targetSourceId").textValue(),type=q.path("targetType").textValue();
    for(var p:rules.partitions(viewer.tenantId(),source,type)){
      for(var key:p.keys()){
        if(type!=null && !key.type.equals(type))continue;
        if(!authorized(p,key,q.path("relationIri").textValue()))continue;
        // The mapping contract does not carry a public title. Never use a file name.
        String id=str(p.bundle().get("scope"),"sourceId");
        if(!id.matches("csv-"+UUID_RE) || id.equals("csv-"+new UUID(0,0)))continue;
        visible.add(new Offer(key.item(id,id),p.generation(),p.visibility()));
      }
    }
    return page(q,viewer.subject(),viewer.authorizationDecisionRef(),visible,cursor,Instant.now().getEpochSecond());
  }

  List<String> authorizedTargets(JsonNode binding,JsonNode definition){
    var spec=binding.get("spec");
    var target=spec.get("target");
    var visible=new ArrayList<String>();
    String source=target.path("sourceId").textValue();
    var destinations=rules.partitions(viewer.tenantId(),source,str(target,"type"));
    if(source!=null && destinations.isEmpty() && future(source,spec,definition))visible.add(FUTURE);
    for(var p:destinations){
      var k=p.key(spec);
      if(k!=null && authorized(p,k,str(definition,"iri")))visible.add(hash(Arrays.asList(p.generation(),p.visibility(),k.id())));
    }
    return visible;
  }

  // A named destination that has never been published needs independent source-level
  // grants. No object grant from another list can stand in for it.
  private boolean future(String source,JsonNode spec,JsonNode definition){
    var scope=new HashMap<String,String>();
    scope.put("sourceRef",source);
    scope.put("canonicalType",spec.at("/target/type").textValue());
    scope.put("relationIri",str(definition,"iri"));
    if(!viewer.permits("urban.relationship.read","source",source,"RESTRICTED",scope))return false;
    for(var c:spec.get("components")){
      scope.put("propertyIri",str(c,"to"));
      if(!viewer.permits("urban.object.read","source",source,"RESTRICTED",scope))return false;
    }
    return true;
  }

  boolean authorized(ReferenceRules.Partition p,Key key,String relation){
    if(!viewer.capabilities().contains("urban.object.read")
        || relation!=null && !viewer.capabilities().contains("urban.relationship.read"))return false;
    if(relation!=null && !LotReferenceReader.modelAllows(rules.db(),p.generation(),relation))return false;
    // Seek by identity, never by a sample value. A denied row must not hide
    // another authorized witness, nor count towards the public page size.
    UUID after=null;
    UUID roleId=UUID.fromString(role(p.identity(),key.node));
    while(true){
      var ids=rules.db().sql("""
          select v.urban_object_id from ouf_udp.codelist_visible_object v
          join ouf_udp.csv_source src on src.tenant=v.tenant_id and src.source_id=v.source_id
          join ouf_udp.csv_member m on m.generation=src.head and m.object_id=v.urban_object_id
          join ouf_udp.csv_identity i on i.source=src.id and i.object_id=m.object_id
          where v.tenant_id=:tenant and v.visible_hash=:h and v.canonical_type=:type and i.role_id=:role
            and (cast(:last as uuid) is null or v.urban_object_id>:last)
            and jsonb_exists_all(v.body->'properties',:fields)
          order by v.urban_object_id limit 64
          """).param("tenant",viewer.tenantId()).param("h",p.generation()).param("type",key.type)
          .param("role",roleId).param("last",after,java.sql.Types.OTHER)
          .param("fields",key.properties().toArray(String[]::new)).query(UUID.class).list();
      if(ids.isEmpty())return false;
      for(var row:lots.linkRows(" and visible_hash=:h and urban_object_id=any(:ids)",viewer,
          s->s.param("h",p.generation()).param("ids",ids.toArray(UUID[]::new)))){
        if(authorizedRow(row,key,relation))return true;
      }
      if(ids.size()<64)return false;
      after=ids.getLast();
    }
  }

  private boolean authorizedRow(Map<String,Object> row,Key key,String relation){
    if(!lots.readableAnchor(row,viewer))return false;
    var body=LotServing.stored((String)row.get("lot_body"));
    Object id=row.get("urban_object_id");
    for(String field:key.properties()){
      if(!LotReferenceReader.readableInput(row,body,viewer,field))return false;
    }
    return relation==null || viewer.permits("urban.relationship.read","relationship",id,"RESTRICTED",
        Map.of("sourceRef",row.get("_policy_source").toString(),"jobRef",row.get("_policy_job").toString(),
            "canonicalType",key.type,"relationIri",relation));
  }

  static ObjectNode page(JsonNode q,String actor,String policy,List<Offer> visible,PageCursor cursor,long now){
    var sorted=visible.stream().sorted(Comparator.comparing((Offer o)->str(o.item,"sourceId"))
        .thenComparing(o->str(o.item,"type")).thenComparing(o->str(o.item,"keyId"))).toList();
    String snapshot=hash(List.of(policy,sorted.stream().map(o->Arrays.asList(o.item,o.generation,o.visibility)).toList()));
    ObjectNode filters=q.deepCopy();
    filters.remove("cursor");
    String scope=hash(List.of("ReferenceKeysPageV1",actor,filters,snapshot));
    int offset=0;
    long expiry=now+900;
    if(q.hasNonNull("cursor")){
      try{
        var data=cursor.open(scope,str(q,"cursor"),12);
        offset=data.getInt();
        expiry=data.getLong();
        need(offset>0 && offset<sorted.size() && now<expiry && expiry<=now+900,409,"CURSOR_STALE");
      }catch(PageCursor.Invalid invalid){throw new ReferenceWire.Error(409,"CURSOR_STALE");}
    }
    var page=JSON.createObjectNode().put("contract","ReferenceKeysPageV1").put("snapshotHash",snapshot);
    var items=page.putArray("items");
    while(items.size()<50 && offset<sorted.size())items.add(sorted.get(offset++).item);
    if(offset<sorted.size())page.put("nextCursor",cursor.seal(scope,ByteBuffer.allocate(12).putInt(offset).putLong(expiry)));
    else page.putNull("nextCursor");
    return page;
  }
}
