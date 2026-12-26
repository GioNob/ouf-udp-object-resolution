package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.function.Supplier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

/** The table of a file as different people read it, from the counts of its generation and object by object. */
final class LotReadings {
  private LotReadings(){}

  private static final List<String> CAPABILITIES=List.of("urban.object.search","urban.object.read","urban.relationship.read",
      "urban.object.related_search","urban.geometry.read");

  private static ServingAuthorizationContext reader(Set<String> missing,Set<String> labels){
    var capabilities=new HashSet<>(CAPABILITIES);
    capabilities.removeAll(missing);
    return new ServingAuthorizationContext("HUMAN","reader",LotRuntimeTest.TENANT,capabilities,labels,"d","r");
  }
  private static List<ServingAuthorizationContext> readers(){
    var readers=new ArrayList<ServingAuthorizationContext>();
    for(var labels:List.of(Set.of("OPEN","RESTRICTED"),Set.of("OPEN"),Set.of("RESTRICTED"),Set.<String>of())){
      readers.add(reader(Set.of(),labels));
      for(String one:CAPABILITIES)readers.add(reader(Set.of(one),labels));
    }
    return readers;
  }

  private static JsonNode answer(Supplier<Object> reading){
    try{return JSON.valueToTree(reading.get());}
    catch(ResponseStatusException refused){return JSON.createObjectNode().put("status",refused.getStatusCode().value()).put("reason",refused.getReason());}
    catch(SecurityException refused){return JSON.createObjectNode().put("refused",refused.getMessage());}
  }

  /** Every page of the table, with its links and without, the receipt and the count of the links. */
  static List<JsonNode> of(JdbcClient db,JsonNode selector,ServingAuthorizationContext auth){
    var lots=LotHeadPostgresTest.serving(db);
    lots.linksChoice=true;
    lots.csvMaxRows=1_000_000;
    var answers=new ArrayList<JsonNode>();
    answers.add(answer(()->lots.csvReceipt(selector,auth)));
    answers.add(answer(()->lots.relatedCount(selector,auth)));
    ObjectNode request=((ObjectNode)selector.deepCopy()).put("pageSize",7);
    request.remove("limit");
    for(boolean links:List.of(false,true)){
      request.put("contract",links?CsvLinks.CONTRACT:"ouf.published-data.v1").remove("cursor");
      for(;;){
        var page=answer(()->links?lots.publishedV2(request,auth):lots.published(request,auth));
        answers.add(page);
        if(!page.path("nextCursor").isTextual())break;
        request.set("cursor",page.get("nextCursor"));
      }
    }
    return answers;
  }

  static int same(JdbcClient db,TransactionTemplate tx,JsonNode selector,String state){return same(db,tx,selector,state,readers());}
  /** Four readers among all. */
  static int same(JdbcClient db,TransactionTemplate tx,JsonNode selector,String state,Random random){
    var readers=new ArrayList<>(readers());
    // Who may read everything goes further than the others.
    var whole=readers.removeFirst();
    Collections.shuffle(readers,random);
    return same(db,tx,selector,state,List.of(whole,readers.get(0),readers.get(1),readers.get(2)));
  }
  /** @return how many readings showed something */
  private static int same(JdbcClient db,TransactionTemplate tx,JsonNode selector,String state,List<ServingAuthorizationContext> readers){
    int shown=0;
    for(var auth:readers){
      assertThat(db.sql("select count(*) from ouf_udp.lot_class").query(Integer.class).single()).isPositive();
      var counted=of(db,selector,auth);
      var one=tx.execute(status->{
        // Without its classes a generation is read as those of before.
        status.setRollbackOnly();
        db.sql("set local session_replication_role=replica").update();
        db.sql("delete from ouf_udp.lot_class").update();
        return of(db,selector,auth);
      });
      assertThat(counted).as(state+" "+auth.capabilities()+auth.allowedDataLabels()).isEqualTo(one);
      shown+=(int)counted.stream().filter(a->!a.has("status") && !a.has("refused")).count();
    }
    return shown;
  }

  /** Other properties, labels, geometries and inputs for the objects of a generation, and its classes written again. */
  static void change(JdbcClient db,String visible,JsonNode include,Random random){
    var names=LotClasses.names(include);
    // Some objects without any value, in a class of their own.
    boolean bare=random.nextInt(3)==0;
    double kept=bare?1:List.of(1.,.9,.5,.1).get(random.nextInt(4));
    var shared=(ObjectNode)read(db.sql("select shared::text from ouf_udp.lot_build where visible_hash=:h").param("h",visible).query(String.class).single());
    if(random.nextInt(4)==0)shared.remove("columnAccess");
    var access=shared.path("columnAccess");
    var fields=new ArrayList<String>();
    access.path("inputs").fieldNames().forEachRemaining(fields::add);
    for(String part:List.of("labels","relations"))for(var e:access.path(part).properties()){
      String label=random.nextInt(3)==0?"RESTRICTED":"OPEN";
      if(e.getValue().isObject())((ObjectNode)e.getValue()).put("label",label);else ((ObjectNode)access.get(part)).put(e.getKey(),label);
    }
    for(String field:fields)if(random.nextInt(4)==0)
      ((ObjectNode)access.get("inputs")).withArray(field).add(fields.get(random.nextInt(fields.size())));
    var objects=new TreeMap<String,JsonNode>();
    db.sql("select urban_object_id::text,body::text from ouf_udp.lot_object where visible_hash=:h order by 1").param("h",visible)
        .query(rs->{objects.put(rs.getString(1),read(rs.getString(2)));});
    boolean geometries=random.nextInt(3)==0,mixed=random.nextInt(3)==0;
    objects.forEach((id,body)->{
      var object=(ObjectNode)body;
      var properties=object.putObject("properties");
      for(String iri:names)if(random.nextDouble()<kept){
        if(geometries && random.nextInt(4)==0)properties.putObject(iri).putObject("geoJson").putArray("coordinates").add(1).add(2);
        else properties.put(iri,"value "+random.nextInt(5));
      }
      if(bare && random.nextInt(3)==0){
        properties.removeAll();
        object.putArray("labels").addObject().put("labelId","BARE");
      }else if(mixed)object.putArray("labels").addObject().put("labelId",random.nextInt(4)==0?"RESTRICTED":"OPEN");
      var inputs=object.putObject("inputRefs");
      for(String field:fields)if(!mixed || random.nextInt(3)>0)
        inputs.putObject(field).put("canonicalType","urn:x").put("revisionId",UUID.randomUUID().toString()).put("objectId",UUID.randomUUID().toString());
    });
    db.sql("update ouf_udp.lot_build set shared=cast(:s as jsonb) where visible_hash=:h").param("s",shared.toString()).param("h",visible).update();
    for(String table:LotClasses.TABLES)db.sql("delete from ouf_udp."+table).update();
    var all=new LotClasses(include,objects);
    // As from two parts, and from the links between them.
    var half=new TreeMap<>(objects.headMap(objects.keySet().stream().skip(objects.size()/2).findFirst().orElseThrow()));
    for(var part:List.of(half,new TreeMap<>(objects.tailMap(half.lastKey(),false)))){
      var classes=new LotClasses(include,part);
      part.keySet().forEach(classes::add);
      classes.write(db,visible,UUID.randomUUID());
    }
    db.sql("select source_object_id::text,relation_iri,target_object_id::text from ouf_udp.lot_edge where visible_hash=:h").param("h",visible)
        .query(rs->{all.link(rs.getString(1),rs.getString(2),rs.getString(3));});
    all.write(db,visible,UUID.randomUUID());
    LotClasses.close(db,visible);
    objects.forEach((id,body)->db.sql("update ouf_udp.lot_object set body=cast(:b as jsonb),class=cast(:c as uuid) where visible_hash=:h and urban_object_id=cast(:id as uuid)")
        .param("b",body.toString()).param("c",all.of(id)).param("h",visible).param("id",id).update());
  }

  /** Answers to the doubts: a value more, or another one, for some objects. */
  static void project(JdbcClient db,String visible,JsonNode include,Random random){
    var names=LotClasses.names(include);
    for(var id:db.sql("select urban_object_id from ouf_udp.lot_object where visible_hash=:h order by 1").param("h",visible).query(UUID.class).list())
      if(random.nextInt(6)==0)db.sql("""
          insert into ouf_udp.codelist_projection(visible_hash,urban_object_id,iri,concept,decision_id,target_ref)
          select :h,:o,:iri,'urn:answer',gen_random_uuid(),c.bundle_ref from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
          where g.visible_hash=:h
          """).param("h",visible).param("o",id).param("iri",names.get(random.nextInt(names.size()))).update();
  }
}
