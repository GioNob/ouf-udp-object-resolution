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
      check(db.sql("""
          insert into ouf_udp.codelist_projection(visible_hash,urban_object_id,effect_key,decision_id,target_ref,iri,concept)
          select v.visible_hash,v.urban_object_id,:k,:d,:target,:iri,:concept from ouf_udp.lot_visible_object v
          where v.visible_hash=:h and v.urban_object_id=:u and v.body->>'handoffId'=:handoff
            and not jsonb_exists(v.body->'properties',:iri)
          """).param("h",row.get("visible_hash")).param("u",row.get("urban_id")).param("k",origin.effect(),java.sql.Types.VARCHAR)
          .param("d",origin.decision(),java.sql.Types.OTHER)
          .param("target",origin.decision()==null?null:str(origin.target().get("scope"),"bundleRef"),java.sql.Types.VARCHAR)
          .param("iri",row.get("iri")).param("concept",concept).param("handoff",row.get("handoff_id")).update()==1);
      // Check the same directed triple used by both serving directions before
      // closing the last dependency. A lost endpoint rolls back the effect too.
      if(!db.sql("""
          select not exists(
            select from ouf_udp.lot_current g
            cross join lateral jsonb_to_recordset(g.document->'suspendedEdges') x(edge jsonb,requires jsonb)
            where g.visible_hash=:h and x.requires @> jsonb_build_array(
              jsonb_build_array(cast(:u as text),cast(:iri as text)))
              and (x.edge is null or (
                not exists(select from jsonb_array_elements(x.requires) req
                  where not exists(select from ouf_udp.codelist_authorized_projection p
                    where p.visible_hash=g.visible_hash and p.urban_object_id=(req->>0)::uuid and p.iri=req->>1))
                and not exists(select from ouf_udp.codelist_visible_edge e
                  where e.visible_hash=g.visible_hash and e.source_object_id=(x.edge->>0)::uuid
                    and e.relation_iri=x.edge->>1 and e.target_object_id=(x.edge->>2)::uuid))))
          """).param("h",row.get("visible_hash")).param("u",row.get("urban_id")).param("iri",row.get("iri"))
          .query(Boolean.class).single())throw PublicationAccessFailure.network();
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
}
