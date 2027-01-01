package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/** D-212. The authenticated INSTALL closes old data before its asynchronous work starts.
 * The mapping alone does not say which native key, datatypes and relation policies were approved. */
final class LotModel {
  private LotModel(){}
  record Limit(boolean identity,SortedSet<String> columns,SortedSet<String> links){
    static final Limit CLOSED=new Limit(false,Collections.emptySortedSet(),Collections.emptySortedSet());
  }

  static ObjectNode pins(JsonNode publication){
    var pins=JSON.createObjectNode();
    var udp=publication.at("/extractionProfile/runtime/udp");
    pins.set("resolution",udp.path("resolution"));
    pins.set("properties",udp.at("/materialization/properties"));
    pins.set("policies",publication.path("dataAccessPolicies"));
    pins.set("adapter",publication.at("/extractionProfile/runtime/execution/adapterProfileRef"));
    return pins;
  }

  private static String iri(JsonNode leaf){return leaf.at("/target/propertyIri").textValue();}
  private static boolean same(JsonNode a,JsonNode b,String... fields){
    for(String field:fields)if(!a.at(field).equals(b.at(field)))return false;
    return true;
  }
  private static boolean policy(JsonNode pins,String kind,String iri,String label){
    int matches=0;
    for(var p:pins.path("policies"))if(kind.equals(p.path("scope").asText()) && iri.equals(p.path("target").asText())){
      if(!label.equals(p.path("label").asText()))return false;
      matches++;
    }
    return matches==1;
  }
  private static boolean permitted(JsonNode pins,JsonNode leaf,JsonNode rule){
    String iri=iri(leaf),label=leaf.path("dataAccessLabel").asText();
    return iri!=null && rule!=null && Set.of("OPEN","ANONYMOUS").contains(label) && policy(pins,"PROPERTY",iri,label)
        && label.equals(rule.path("accessLabel").asText()) && rule.hasNonNull("datatype");
  }
  private static Map<String,JsonNode> identities(JsonNode b){
    var keys=new TreeMap<String,JsonNode>();
    for(var field:b.path("include"))if("IDENTITY".equals(field.at("/target/role").asText()))
      keys.put(str(field,"field"),field.get("target"));
    return keys;
  }
  private static boolean groups(JsonNode a,JsonNode b){
    var previous=index(a.get("groups"),"id");
    if(previous.size()!=b.path("groups").size())return false;
    for(var group:b.get("groups")){
      var old=previous.get(str(group,"id"));
      if(old==null || !same(old,group,"/action","/when","/key","/scope","/classIri"))return false;
    }
    return true;
  }
  private static boolean sameLeaf(JsonNode a,JsonNode b){
    return b!=null && same(a,b,"/target","/action","/reader","/transformations","/constructor","/nativeList",
        "/dependsOn","/role","/valueMapRef","/codelist");
  }
  private static Set<String> inputs(JsonNode leaf){
    var required=new HashSet<String>();
    for(var dep:leaf.path("dependsOn"))required.add(dep.asText());
    for(var route:leaf.at("/codelist/rule/routes"))
      if(!leaf.get("field").equals(route.get("field")))required.add(route.path("field").asText());
    for(var input:leaf.at("/constructor/inputs"))
      if(!leaf.get("field").equals(input.get("fieldName")))required.add(input.path("fieldName").asText());
    return required;
  }

  /** IAM must still allow every input at read time. For a different object an IRI alone proves no authority. */
  static ObjectNode dependencies(JsonNode mapping){
    var fields=index(mapping.get("include"),"field");
    var inputs=new TreeMap<String,Set<String>>();
    for(var leaf:fields.values()){
      var deps=inputs.computeIfAbsent(iri(leaf),k->new TreeSet<>());
      for(var name:inputs(leaf)){
        var source=fields.get(name);
        deps.add(source!=null && same(source,leaf,"/target/node")?iri(source):"");
      }
    }
    return JSON.valueToTree(inputs);
  }

  /** Compare once per approval. If any occurrence of an IRI is unsafe the IRI is unsafe everywhere.
   * Start with no proved inputs, so missing inputs and cycles never become a proof. */
  static Limit compare(JsonNode old,JsonNode left,JsonNode next,JsonNode right){
    if(!left.path("resolution").isObject() || !left.hasNonNull("adapter")
        || !left.path("properties").isArray() || !right.path("properties").isArray()
        || !same(left,right,"/resolution","/adapter") || !"SCHEMA".equals(old.at("/source/mode").asText())
        || !same(old,next,"/scope/tenant","/scope/sourceId","/scope/typeCode","/source/mode","/source/unitProfileRef/unitRef",
            "/roots","/authorityPolicyRef","/changeRepresentationProfile")
        || !groups(old,next) || !identities(old).equals(identities(next)))return Limit.CLOSED;
    var projections=index(next.get("projections"),"typeCode");
    boolean graph=same(old,next,"/nodes","/projections");
    for(var p:old.get("projections"))if(p.path("step").asInt()==0 && !p.equals(projections.get(str(p,"typeCode"))))
      return Limit.CLOSED;
    var before=index(old.get("include"),"field");
    var after=index(next.get("include"),"field");
    var keys=new HashSet<>(identities(old).keySet());
    for(var g:old.get("groups"))for(var key:g.path("key"))keys.add(key.asText());
    var rules=index(left.get("properties"),"propertyIri");
    var newer=index(right.get("properties"),"propertyIri");
    for(String key:keys){
      var field=before.get(key);
      if(field==null || !sameLeaf(field,after.get(key)))return Limit.CLOSED;
      var previous=rules.get(iri(field));
      var current=newer.get(iri(field));
      if(previous==null || current==null || !same(previous,current,"/sourceField","/datatype"))return Limit.CLOSED;
    }
    var maps=index(old.get("valueMaps"),"valueMapRef");
    var changed=index(next.get("valueMaps"),"valueMapRef");
    var possible=new HashSet<String>();
    for(var entry:before.entrySet()){
      var leaf=entry.getValue();
      var other=after.get(entry.getKey());
      String iri=iri(leaf);
      if(!sameLeaf(leaf,other) || !same(leaf,other,"/dataAccessLabel")
          || !permitted(left,leaf,rules.get(iri)) || !permitted(right,other,newer.get(iri))
          || !rules.get(iri).equals(newer.get(iri)) || !graph && !"record".equals(leaf.at("/target/node").asText()))continue;
      if(leaf.hasNonNull("valueMapRef")){
        String ref=str(leaf,"valueMapRef");
        if(!maps.containsKey(ref) || !maps.get(ref).equals(changed.get(ref)))continue;
      }
      possible.add(entry.getKey());
    }
    var dependencies=new HashMap<String,Set<String>>();
    before.forEach((name,leaf)->dependencies.put(name,inputs(leaf)));
    var proved=new HashSet<String>();
    boolean progress;
    do{
      progress=false;
      for(var name:possible)if(proved.containsAll(dependencies.get(name)))progress|=proved.add(name);
    }while(progress);
    var columns=new TreeSet<String>();
    proved.forEach(name->columns.add(iri(before.get(name))));
    for(boolean again=true;again;){
      again=false;
      for(var fields:List.of(before,after))for(var entry:fields.entrySet()){
        var leaf=entry.getValue();
        boolean ok=proved.contains(entry.getKey());
        if(ok)for(String dep:dependencies.get(entry.getKey()))ok&=columns.contains(iri(fields.get(dep)));
        if(!ok)again|=columns.remove(iri(leaf));
      }
    }
    // A changed graph or an unproved input cannot authorize a path, key or shared child by inference.
    var links=new TreeSet<String>();
    boolean paths=graph && before.values().stream().filter(f->!"record".equals(f.at("/target/node").asText()))
        .allMatch(f->columns.contains(iri(f)));
    for(var node:old.get("nodes"))for(var hop:node.get("path")){
      String rel=str(hop,"propertyIri");
      paths&=policy(left,"RELATIONSHIP",rel,"OPEN") && policy(right,"RELATIONSHIP",rel,"OPEN");
      for(var key:hop.path("key"))paths&=before.containsKey(key.asText()) && columns.contains(iri(before.get(key.asText())));
      links.add(rel);
    }
    if(!paths)links.clear();
    return new Limit(true,columns,links);
  }

  /** Called after checking both attestations under the same source lock as promotion.
   * A periodic source has one configured partition key. A change of type must close its old partition too. */
  static void approve(JdbcClient db,UUID attestation,JsonNode mapping,JsonNode publication){
    var scope=mapping.get("scope");
    String ref=str(scope,"bundleRef"),tenant=str(scope,"tenant"),source=str(scope,"sourceId");
    var pins=pins(publication);
    pins.set("inputs",dependencies(mapping));
    record Prior(JsonNode mapping,JsonNode pins){}
    var previous=db.sql("""
        select r.mapping::text,m.pins::text from ouf_udp.lot_model m
        join ouf_udp.lot_install_request r using(attestation_ref)
        where m.tenant_id=:t and m.source_id=:s and m.successor is null for update of m
        """).param("t",tenant).param("s",source).query((rs,i)->new Prior(read(rs.getString(1)),read(rs.getString(2)))).list();
    Limit limit=Limit.CLOSED;
    if(previous.size()==1){
      var old=previous.getFirst();
      check(mapping.path("configRevision").asLong()>old.mapping().path("configRevision").asLong());
      limit=compare(old.mapping(),old.pins(),mapping,pins);
    }
    if(!previous.isEmpty()){
      // Several approvals may precede the next successful read. Intersect, never replace, every older limit.
      db.sql("""
          update ouf_udp.lot_model set successor=:r,same_identity=same_identity and :same,
            columns=ouf_udp.model_intersection(columns,cast(:cols as jsonb)),
            links=ouf_udp.model_intersection(links,cast(:links as jsonb))
          where tenant_id=:t and source_id=:s
          """).param("t",tenant).param("s",source).param("r",ref).param("same",limit.identity())
          .param("cols",JSON.valueToTree(limit.columns()).toString()).param("links",JSON.valueToTree(limit.links()).toString()).update();
      var partitions=db.sql("""
          update ouf_udp.lot_partition s set read_number=read_number+1
          from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
          join ouf_udp.lot_model m using(bundle_ref)
          where s.visible_hash=g.visible_hash and m.successor=:r returning s.id
          """).param("r",ref).query(String.class).list();
      for(String partition:partitions)OpenDataState.visibility(db,partition,Visibility.Open.NOTHING,true,"WITHDRAWAL");
    }
    db.sql("""
        insert into ouf_udp.lot_model(attestation_ref,bundle_ref,tenant_id,source_id,pins)
        values(:id,:r,:t,:s,cast(:pins as jsonb))
        """).param("id",attestation).param("r",ref).param("t",tenant).param("s",source).param("pins",pins.toString()).update();
  }

  static boolean warn(boolean changed,long held,long total){
    return changed && total>0 && held>=total-held;
  }

  /** Count the rows in the signed outcome, not the distinct ids or projections. Also covers a blocked first read. */
  static void observe(JdbcClient db,LotIntake.Scope scope,JsonNode event){
    observe(db,scope,event,0);
  }

  static void observe(JdbcClient db,LotIntake.Scope scope,JsonNode event,long quarantined){
    long held=LotOccurrence.heldRows(event)+quarantined,total=event.path("rows").asLong();
    if(held==0)return;
    boolean changed=db.sql("""
        select exists(select from ouf_udp.lot_model where successor=:r)
          and not exists(select from ouf_udp.lot_candidate where bundle_ref=:r and state='PROMOTED')
        """).param("r",scope.ref()).query(Boolean.class).single();
    if(!warn(changed,held,total))return;
    int created=db.sql("""
        insert into ouf_udp.lot_model_warning(bundle_ref,candidate_id,held,total)
        values(:r,:id,:held,:total)
        on conflict(bundle_ref) do update set held=excluded.held
          where lot_model_warning.candidate_id=excluded.candidate_id and lot_model_warning.held<excluded.held
        """).param("r",scope.ref()).param("id",scope.id()).param("held",held).param("total",total).update();
    if(created==1)org.springframework.transaction.support.TransactionSynchronizationManager.registerSynchronization(
        new org.springframework.transaction.support.TransactionSynchronization(){
          @Override public void afterCommit(){
            org.slf4j.LoggerFactory.getLogger(LotModel.class).warn("UDP_LOT_MODEL_HELD_ROWS held={} total={}",held,total);
          }
        });
  }
}
