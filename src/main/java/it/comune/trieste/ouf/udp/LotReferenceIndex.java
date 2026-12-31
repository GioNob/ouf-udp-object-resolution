package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotReferences.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.Types;
import java.util.*;
import java.util.function.Consumer;
import org.springframework.jdbc.core.simple.JdbcClient;

/** A posting belongs to one immutable input side. Arrival or withdrawal of the
 * other side never rewrites this one. Different original texts can share a key. */
record LotReferenceIndex(String id,Plan plan) {
  record Posting(UUID origin,boolean offered,List<JsonNode> text,List<String> key){}
  static final int BLOCK=2000;

  static LotReferenceIndex parse(JsonNode spec){
    String id=hash(spec);
    var r=spec.path("rule");
    if(!r.path("attiva").asBoolean())return new LotReferenceIndex(id,null);
    var target=r.path("a");
    var placeholders=new HashSet<String>();
    for(var x:r.path("segnaposto"))placeholders.add(x.asText());
    var columns=names(r,"colonne");
    var separator=r.path("separatore").textValue();
    if(separator!=null)check(!separator.isEmpty() && (columns.size()==1 || r.has("profilo")));
    var direction=str(r,"verso");
    check(Set.of("diretto","inverso").contains(direction));
    var rule=new Rule(str(spec,"id"),str(r,"da"),str(target,"elenco"),str(r,"relazione"),str(r,"inversa"),
        "inverso".equals(direction),columns,separator,placeholders,str(target,"tipo"),limit(r,"max_a"),limit(r,"max_da"));
    String keyName=str(target,"chiave");
    Key key=null;
    var type=spec.path("declaration");
    if(type.isObject()){
      var definition=type.path("chiavi").path(keyName);
      var parents=new HashSet<String>();
      for(var parent:type.path("sottotipo_di"))parents.add(parent.asText());
      key=new Key(str(type,"tipo"),parents,definition.isObject()?names(definition,"campi"):List.of(),
          definition.isObject()?Mode.parse(str(definition,"confronto")):Mode.identico);
    }
    var profile=r.has("profilo")?LotReferenceProfile.parse(id,r.get("profilo"),rule,key):null;
    if(!spec.has("sourceReaders"))return new LotReferenceIndex(id,new Plan(rule,key,profile));
    var from=names(spec,"sourceReaders");
    var to=names(spec,"targetReaders");
    check(profile!=null && from.size()==columns.size() && to.size()==from.size());
    return new LotReferenceIndex(id,new Plan(rule,key,profile,from,to));
  }

  private static List<String> names(JsonNode definition,String key){
    var a=definition.path(key);
    check(a.isArray() && !a.isEmpty());
    var names=new ArrayList<String>();
    for(var name:a){
      check(name.isTextual() && !name.textValue().isBlank());
      names.add(name.textValue());
    }
    return List.copyOf(names);
  }

  private static Integer limit(JsonNode r,String field){
    if(!r.hasNonNull(field))return null;
    var n=r.get(field);
    check(n.isIntegralNumber() && n.canConvertToInt() && n.intValue()>=0);
    return n.intValue();
  }

  void post(String list,UUID obj,JsonNode properties,Consumer<Posting> out){
    if(plan.rule().from().equals(list))for(var token:plan.citations(properties))
      out.accept(new Posting(obj,false,token.text(),token.key()));
    if(plan.rule().to().equals(list)){
      var offer=plan.offering(properties);
      if(offer!=null)out.accept(new Posting(obj,true,offer.text(),offer.key()));
    }
  }

  static List<LotReferenceIndex> active(JdbcClient db,String tenant,String list){
    return db.sql("""
        select active::text from ouf_udp.lot_reference_install
        where tenant_id=:t and active#>>'{rule,attiva}'='true'
          and :list in (active#>>'{rule,da}',active#>>'{rule,a,elenco}')
        order by rule_id
        """).param("t",tenant).param("list",list).query(String.class).list().stream()
        .map(s->parse(read(s))).toList();
  }

  static ObjectNode inputs(JsonNode body){
    var values=JSON.createObjectNode();
    body.path("properties").properties().forEach(e->{
      var original=body.path("referenceOriginals").get(e.getKey());
      values.set(e.getKey(),original==null?e.getValue():original);
    });
    return values;
  }

  static void write(JdbcClient db,String list,String visible,List<LotReferenceIndex> indexes,Map<String,JsonNode> objects){
    write(db,list,visible,indexes,objects,false);
  }

  static void write(JdbcClient db,String list,String visible,List<LotReferenceIndex> indexes,Map<String,JsonNode> objects,boolean stage){
    for(var index:indexes){
      var batch=JSON.createArrayNode();
      objects.forEach((id,body)->index.postInputs(list,UUID.fromString(id),body,(posting,required)->{
        var item=batch.addObject().put("origin",id).put("offered",posting.offered());
        if(stage)item.put("handoff",str(body,"handoffId"));
        if(required!=null)item.set("required",required.deepCopy());
        if(posting.key()!=null)item.set("canonical",JSON.valueToTree(posting.key()));
        if(posting.text()!=null)item.set("original",JSON.valueToTree(posting.text()));
        if(batch.size()>=BLOCK){
          index.flush(db,visible,batch,stage);
          batch.removeAll();
        }
      }));
      if(!batch.isEmpty())index.flush(db,visible,batch,stage);
    }
  }

  // An overlay can complete either side, including a tuple with ordinary fields.
  // Limit the proof to that side's projected inputs: an unrelated withdrawal
  // must not suppress a valid posting. Base postings remain immutable.
  void postInputs(String list,UUID obj,JsonNode body,java.util.function.BiConsumer<Posting,JsonNode> out){
    var values=inputs(body);
    var projections=body.path("projections");
    if(projections.isMissingNode()){
      post(list,obj,values,p->out.accept(p,null));
      return;
    }
    for(boolean offer:List.of(false,true)){
      if(!list.equals(offer?plan.rule().to():plan.rule().from()) || offer && plan.key()==null)continue;
      var fields=offer?plan.key().fields():plan.rule().columns();
      var needed=fields.stream().distinct().filter(projections::has).toList();
      if(needed.isEmpty())continue;
      variants(needed,projections,values,JSON.createObjectNode(),required->
          post(list,obj,values,p->{if(p.offered()==offer)out.accept(p,required);}));
    }
  }

  // Keep the alternatives private. Only the tuple currently authorized by
  // the serving projection can pass the view, even after a grant changes.
  private static void variants(List<String> fields,JsonNode projections,ObjectNode values,ObjectNode required,
                               Consumer<JsonNode> emit){
    if(required.size()==fields.size()){emit.accept(required);return;}
    String field=fields.get(required.size());
    for(var value:projections.get(field)){
      values.set(field,value);
      required.set(field,value);
      variants(fields,projections,values,required,emit);
      required.remove(field);
    }
    values.remove(field);
  }

  private void flush(JdbcClient db,String visible,JsonNode batch,boolean stage){
    String insert=stage?"""
        insert into ouf_udp.lot_reference_staged(batch,origin,handoff,projected,key_hash,link_hash,plan,offered,original,canonical)
        select :h,x.origin,x.handoff,x.required,
        """:"""
        insert into ouf_udp.lot_open_link(visible_hash,origin,relation_iri,direction,projected,key_hash,link_hash,
          plan,offered,original,canonical)
        select :h,x.origin,:iri,:direction,x.required,
        """;
    var query=db.sql(insert+"""
          'sha256:'||encode(sha256(convert_to(coalesce(x.canonical::text,'null'),'UTF8')),'hex'),
          sha256(convert_to(jsonb_build_array(:plan,x.origin,x.offered,x.original,x.required)::text,'UTF8')),
          :plan,x.offered,x.original,x.canonical
        from jsonb_to_recordset(cast(:batch as jsonb)) x(origin uuid,offered boolean,original jsonb,canonical jsonb,handoff text,required jsonb)
        order by x.origin on conflict do nothing
        """).param("h",visible);
    if(!stage)query.param("iri",plan.rule().relation()).param("direction",plan.rule().reversed()?"INVERSE":"FORWARD");
    query
        .param("plan",id).param("batch",batch.toString()).update();
  }

  /** One keyset page; read the stored projection, never a previous match. */
  static UUID page(JdbcClient db,String list,String visible,List<LotReferenceIndex> indexes,UUID after){
    lockInputs(db,visible);
    var objects=new LinkedHashMap<String,JsonNode>();
    db.sql("""
        select o.urban_object_id::text,o.reference_input::text
        from ouf_udp.lot_reference_input o where o.visible_hash=:h and (cast(:after as uuid) is null or o.urban_object_id>:after)
        order by o.urban_object_id limit :limit
        """).param("h",visible).param("after",after,Types.OTHER).param("limit",BLOCK)
        .query(rs->{objects.put(rs.getString(1),LotServing.stored(rs.getString(2)));});
    write(db,list,visible,indexes,objects);
    projected(db,list,visible,indexes,objects.keySet().stream().map(UUID::fromString).toList(),null);
    return objects.size()<BLOCK?null:UUID.fromString(objects.lastEntry().getKey());
  }

  // Serialize publication of new inputs with a page of a pending installation.
  // Either its page sees the projection or the writer sees the pending plan.
  static final String INPUT_LOCK="hashtextextended('lot-reference-input/'||:h,0)";
  private static void lockInputs(JdbcClient db,String visible){
    db.sql("select pg_advisory_xact_lock("+INPUT_LOCK+")")
        .param("h",visible).query().singleRow();
  }

  static void recovered(JdbcClient db,String visible,Set<UUID> ids){
    if(ids.isEmpty())return;
    lockInputs(db,visible);
    var scope=db.sql("select tenant_id,partition_id from ouf_udp.lot_current where visible_hash=:h")
        .param("h",visible).query().listOfRows().stream().findFirst().orElseThrow(LotHead::denied);
    // Serialize the change of the immutable input set with a successor's
    // composition. A recovery that lost the generation rolls back with it.
    db.sql("""
        insert into ouf_udp.lot_reference_epoch as e(visible_hash,revision) values(:h,1)
        on conflict(visible_hash) do update set revision=e.revision+1
        """).param("h",visible).update();
    String tenant=(String)scope.get("tenant_id"),list=(String)scope.get("partition_id");
    // One snapshot: activation can move a plan from pending to active at any time.
    var indexes=new ArrayList<LotReferenceIndex>();
    db.sql("""
        select candidate.spec::text,candidate.preparing from ouf_udp.lot_reference_install i
        cross join lateral (values (i.active,false),(i.pending,true)) candidate(spec,preparing)
        where i.tenant_id=:t and (not candidate.preparing or not i.held)
          and candidate.spec#>>'{rule,attiva}'='true'
          and :list in (candidate.spec#>>'{rule,da}',candidate.spec#>>'{rule,a,elenco}')
        """).param("t",tenant).param("list",list).query(rs->{
          try{indexes.add(parse(read(rs.getString(1))));}
          catch(IllegalArgumentException invalid){
            // Only the installer may hold a defective pending definition.
            if(!rs.getBoolean(2))throw invalid;
          }
        });
    projected(db,list,visible,indexes,List.copyOf(ids),null);
  }

  static void projected(JdbcClient db,String list,String visible,List<LotReferenceIndex> indexes,List<UUID> ids,String batch){
    if(indexes.isEmpty())return;
    for(int start=0;start<ids.size();start+=BLOCK){
      var objects=new LinkedHashMap<String,JsonNode>();
      db.sql("""
          with fields as (
            select urban_object_id,iri,jsonb_agg(distinct concept) vals from ouf_udp.codelist_projection
            where visible_hash=:h and urban_object_id=any(:ids) group by urban_object_id,iri)
          select o.urban_object_id::text,o.reference_input::text,p.props::text
          from (select urban_object_id,jsonb_object_agg(iri,vals) props from fields group by urban_object_id) p
          join ouf_udp.lot_reference_input o on o.visible_hash=:h and o.urban_object_id=p.urban_object_id
          """).param("h",visible).param("ids",ids.subList(start,Math.min(ids.size(),start+BLOCK)).toArray(UUID[]::new))
          .query(rs->{
            var input=(ObjectNode)LotServing.stored(rs.getString(2));
            input.set("projections",LotServing.stored(rs.getString(3)));
            objects.put(rs.getString(1),input);
          });
      write(db,list,batch==null?visible:batch,indexes,objects,batch!=null);
    }
  }
}
