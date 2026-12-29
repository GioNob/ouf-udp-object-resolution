package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotReferences.*;
import com.fasterxml.jackson.databind.JsonNode;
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
    if(separator!=null)check(!separator.isEmpty() && columns.size()==1);
    var direction=str(r,"verso");
    check(Set.of("diretto","inverso").contains(direction));
    var rule=new Rule(str(spec,"id"),str(r,"da"),str(target,"elenco"),str(r,"relazione"),str(r,"inversa"),
        "inverso".equals(direction),columns,separator,placeholders,str(target,"tipo"),limit(r,"max_a"),limit(r,"max_da"));
    Key key=null;
    var type=spec.path("declaration");
    if(type.isObject()){
      var definition=type.path("chiavi").path(str(target,"chiave"));
      var parents=new HashSet<String>();
      for(var parent:type.path("sottotipo_di"))parents.add(parent.asText());
      key=new Key(str(type,"tipo"),parents,definition.isObject()?names(definition,"campi"):List.of(),
          definition.isObject()?Mode.valueOf(str(definition,"confronto")):Mode.identico);
    }
    return new LotReferenceIndex(id,new Plan(rule,key));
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
      var key=plan.offer(properties);
      if(key!=null)out.accept(new Posting(obj,true,null,key));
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

  static JsonNode inputs(JsonNode body){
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
      objects.forEach((id,body)->index.post(list,UUID.fromString(id),inputs(body),posting->{
        var item=batch.addObject().put("origin",id).put("offered",posting.offered());
        if(stage)item.put("handoff",str(body,"handoffId"));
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

  private void flush(JdbcClient db,String visible,JsonNode batch,boolean stage){
    String insert=stage?"""
        insert into ouf_udp.lot_reference_staged(batch,origin,handoff,key_hash,link_hash,plan,offered,original,canonical)
        select :h,x.origin,x.handoff,
        """:"""
        insert into ouf_udp.lot_open_link(visible_hash,origin,relation_iri,direction,key_hash,link_hash,
          plan,offered,original,canonical)
        select :h,x.origin,:iri,:direction,
        """;
    var query=db.sql(insert+"""
          'sha256:'||encode(sha256(convert_to(coalesce(x.canonical::text,'null'),'UTF8')),'hex'),
          sha256(convert_to(jsonb_build_array(:plan,x.origin,x.offered,x.original)::text,'UTF8')),
          :plan,x.offered,x.original,x.canonical
        from jsonb_to_recordset(cast(:batch as jsonb)) x(origin uuid,offered boolean,original jsonb,canonical jsonb,handoff text)
        order by x.origin on conflict do nothing
        """).param("h",visible);
    if(!stage)query.param("iri",plan.rule().relation()).param("direction",plan.rule().reversed()?"INVERSE":"FORWARD");
    query
        .param("plan",id).param("batch",batch.toString()).update();
  }

  /** One keyset page; read the stored projection, never a previous match. */
  static UUID page(JdbcClient db,String list,String visible,List<LotReferenceIndex> indexes,UUID after){
    var objects=new LinkedHashMap<String,JsonNode>();
    db.sql("""
        select o.urban_object_id::text,o.reference_input::text
        from ouf_udp.lot_reference_input o where o.visible_hash=:h and (cast(:after as uuid) is null or o.urban_object_id>:after)
        order by o.urban_object_id limit :limit
        """).param("h",visible).param("after",after,Types.OTHER).param("limit",BLOCK)
        .query(rs->{objects.put(rs.getString(1),LotServing.stored(rs.getString(2)));});
    write(db,list,visible,indexes,objects);
    return objects.size()<BLOCK?null:UUID.fromString(objects.lastEntry().getKey());
  }
}
