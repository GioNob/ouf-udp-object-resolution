package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Resolve only the current pointer. The raw pointer alone never authorizes a read. */
record OpenDataSource(Visibility.DataSet data,Visibility.State visibility,JsonNode selector,
                      LotServing.Generation generation,long readNumber,String tenant,String permit) {
  static OpenDataSource current(LotServing lots,String partition,String tenant){
    var db=lots.db;
    var row=db.sql("""
        select s.read_number,c.bundle_ref,p.bundle::text,p.source_id,
          (select jsonb_agg(a.event_id order by a.producer)::text from
            (select distinct on (producer) producer,event_id from ouf_udp.lot_authority_event
              where tenant_id=p.tenant_id and source_id=p.source_id and bundle_ref=p.bundle_ref
              order by producer,seq desc) a) grants
        from ouf_udp.lot_partition s join ouf_udp.lot_generation g on s.visible_hash=g.visible_hash
        join ouf_udp.lot_candidate c on c.id=g.candidate_id join ouf_udp.lot_profile p using(bundle_ref)
        where s.id=:p and p.tenant_id=:tenant
        """).param("p",partition).param("tenant",tenant).query().listOfRows().stream().findFirst().orElseThrow(LotServing::invisible);
    var ref=(String)row.get("bundle_ref");
    var mapping=read((String)row.get("bundle"));
    // The Internet grant and the exporter are CSV-only. An interface has no such grant, even for retained values.
    if(!"CSV".equals(mapping.at("/source/mode").textValue()))throw LotServing.invisible();
    var data=new Visibility.DataSet(partition,ref,mapping);
    var selector=JSON.createObjectNode().put("publicationRef",ref).put("sourceId",(String)row.get("source_id"))
        .put("canonicalType",str(mapping.get("scope"),"typeCode")).put("practiceRef",str(mapping,"onboardingVersionId"));
    var generation=lots.generation(selector,tenant);
    var state=new Visibility(db).state(data);
    if(state.withdrawn())throw LotServing.invisible();
    return new OpenDataSource(data,state,selector,generation,((Number)row.get("read_number")).longValue(),tenant,
        hash(List.of(ref,Objects.toString(row.get("grants"),""))));
  }

  static void lock(JdbcClient db,String partition){
    db.sql("select id from ouf_udp.lot_partition where id=:p for update").param("p",partition).query(String.class).single();
  }

  static boolean hasTerms(JsonNode rule){
    for(var column:rule.path("columns"))if(column.has("term"))return true;
    return false;
  }

  static String meaning(JsonNode mapping,JsonNode rule){
    String original=meaning(mapping);
    return hasTerms(rule)?hash(List.of(original,mapping.at("/model/catalog"),rule.get("columns"))):original;
  }

  // Legacy rules do not pin a semantic release.
  static String meaning(JsonNode mapping){
    var columns=JSON.createArrayNode();
    for(var leaf:mapping.path("include")){
      var column=columns.addObject();
      for(String key:List.of("field","target","reader","transformations","constructor","nativeList","dependsOn","role"))
        if(leaf.has(key))column.set(key,leaf.get(key));
      if(leaf.hasNonNull("codelist"))column.set("codelist",leaf.at("/codelist/rule"));
      else if(leaf.hasNonNull("valueMapRef"))column.set("map",index(mapping.get("valueMaps"),"valueMapRef").get(str(leaf,"valueMapRef")));
    }
    var nodes=JSON.createArrayNode();
    for(var node:mapping.path("nodes")){
      var path=nodes.addObject();
      for(String key:List.of("id","parent","path","portion"))if(node.has(key))path.set(key,node.get(key));
    }
    var groups=JSON.createArrayNode();
    for(var group:mapping.path("groups")){
      var shape=groups.addObject();
      for(String key:List.of("id","action","when","key","scope","classIri"))if(group.has(key))shape.set(key,group.get(key));
    }
    return hash(List.of(columns,nodes,mapping.get("projections"),groups));
  }
}
