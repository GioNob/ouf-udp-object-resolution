package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

import org.springframework.jdbc.core.simple.JdbcClient;
import it.comune.trieste.ouf.udp.CodelistRecoveryOutbox.Claim;

final class CodelistRecoveryProjection {
  /** Origin of the link: exactly one of a rechecked rule or a person's decision. */
  record Origin(String effect,UUID decision,JsonNode target,String revision){}

  static void publish(JdbcClient db,CanonicalMaterializer materializer,Claim work,Map<String,Object> row,String concept){
    publish(db,materializer,new Origin(CodelistRecoveryApi.key(work.request()),null,work.target(),
        str(work.request(),"expectedSourceRevision")),row,concept);
  }

  static void publish(JdbcClient db,CanonicalMaterializer materializer,Origin origin,Map<String,Object> row,String concept){
    if(row.get("visible_hash")!=null){
      check(publish(db,origin,List.of(row),concept).size()==1);
    }else{
      var original=db.sql("""
          select h.payload_json::text payload,p.profile::text profile from ouf_udp.handoff_intake h
          join ouf_udp.api_property_profile p using(handoff_id)
          join ouf_udp.api_source_object u on u.current_handoff=h.handoff_id
          join ouf_udp.urban_object_record o on o.urban_object_id=u.urban_object_id
          where h.handoff_id=:h and u.urban_object_id=:u and u.state='ACTIVE' and o.status='ACTIVE'
            and u.last_revision::text=:revision for update of u,o
          """).param("h",row.get("handoff_id")).param("u",row.get("urban_id"))
          .param("revision",origin.revision()).query().singleRow();
      var profile=JSON.convertValue(read((String)original.get("profile")),UdpPorts.MaterializationProfile.class);
      materializer.recoverConcept((String)row.get("handoff_id"),(UUID)row.get("urban_id"),
          LotIntake.map(read((String)original.get("payload"))),profile,(String)row.get("iri"),concept,origin.target());
    }
  }

  /**
   * Adds the link to many rows of one published lot with one reading of its authority. All rows share lot and property.
   * Returns the objects linked: an object that is no longer visible, or already has a value, is left out.
   */
  static Set<UUID> publish(JdbcClient db,Origin origin,List<Map<String,Object>> rows,String concept){
    var items=JSON.createArrayNode();
    for(var row:rows)items.addObject().put("u",row.get("urban_id").toString()).put("handoff",(String)row.get("handoff_id"));
    Object lot=rows.getFirst().get("visible_hash"),iri=rows.getFirst().get("iri");
    var linked=new HashSet<>(db.sql("""
        with item as materialized (select * from jsonb_to_recordset(cast(:items as jsonb)) x(u uuid,handoff text))
        insert into ouf_udp.codelist_projection(visible_hash,urban_object_id,effect_key,decision_id,target_ref,iri,concept)
        select v.visible_hash,v.urban_object_id,:k,:d,:target,:iri,:concept from ouf_udp.lot_visible_object v
        join item on item.u=v.urban_object_id and item.handoff=v.body->>'handoffId'
        where v.visible_hash=:h and not jsonb_exists(v.body->'properties',:iri)
          and not exists(select from ouf_udp.lot_current g join ouf_udp.lot_model m on m.bundle_ref=v.bundle_ref
            left join ouf_udp.publication_visibility_current s on s.partition_id=g.partition_id
            where g.visible_hash=v.visible_hash and not jsonb_exists(ouf_udp.model_allowed(m.columns,s.columns),:iri))
        returning urban_object_id
        """).param("items",items.toString()).param("h",lot).param("k",origin.effect(),java.sql.Types.VARCHAR)
        .param("d",origin.decision(),java.sql.Types.OTHER)
        .param("target",origin.decision()==null?null:str(origin.target().get("scope"),"bundleRef"),java.sql.Types.VARCHAR)
        .param("iri",iri).param("concept",concept).query(UUID.class).list());
    // Check the same directed triple used by both serving directions before
    // closing the last dependency. A lost endpoint rolls back the effect too.
    if(!linked.isEmpty() && !db.sql("""
        with item as materialized (select * from jsonb_to_recordset(cast(:items as jsonb)) x(u text)),
        touched as materialized (
          select g.visible_hash,x.edge,x.requires,coalesce(x.source_hash,x.target_hash) as other from ouf_udp.lot_current g join ouf_udp.lot_waiting_edge x using(visible_hash)
          cross join lateral jsonb_array_elements(x.requires) need
          where g.visible_hash=:h and need->>1=:iri and need->>0 in (select u from item))
        select not exists(select from touched x where x.edge is null or (
          not exists(select from jsonb_array_elements(x.requires) req
            where not exists(select from ouf_udp.codelist_authorized_projection p
              where p.visible_hash=x.visible_hash and p.urban_object_id=(req->>0)::uuid and p.iri=req->>1))
          and not exists(select from ouf_udp.codelist_visible_edge e
            where e.visible_hash=x.visible_hash and e.source_object_id=(x.edge->>0)::uuid
              and e.relation_iri=x.edge->>1 and e.target_object_id=(x.edge->>2)::uuid)
          -- The other end was withdrawn: there is nothing to wait for.
          and not exists(select from ouf_udp.lot_hidden d where d.visible_hash in (x.visible_hash,x.other)
            and d.urban_object_id in ((x.edge->>0)::uuid,(x.edge->>2)::uuid))))
        """).param("items",items.toString()).param("h",lot).param("iri",iri).query(Boolean.class).single())
      throw PublicationAccessFailure.network();
    LotReferenceIndex.recovered(db,(String)lot,linked);
    return linked;
  }
}
