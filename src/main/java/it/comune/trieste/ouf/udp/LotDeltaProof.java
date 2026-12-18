package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotDeltaGraph.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import org.springframework.core.env.PropertyResolver;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Explicitly constructed by the private bench. Never a Spring worker or a serving path. */
record LotDeltaProof(JdbcClient db,TransactionTemplate tx,LotHead head,LotPromotion promotion,
                     HandoffIntakeService intake,PropertyResolver settings) {
  private record Pin(JsonNode current,JsonNode bundle,JsonNode outcome,JsonNode document,long generation,
                     List<External> external,Set<String> retired,Map<UUID,String> rawPins){}

  private boolean enabled(){
    return "true".equals(settings.getProperty("OUF_PERIODIC_V_QUALIFICATION"))
        && "true".equals(settings.getProperty("ouf.udp.deferred-visibility.delta-proof-enabled"))
        && "true".equals(settings.getProperty("ouf.udp.deferred-visibility.periodic-enabled"))
        && "true".equals(settings.getProperty("ouf.udp.deferred-visibility.enabled"))
        && "false".equals(settings.getProperty("ouf.udp.deferred-visibility.draining","false"))
        && head.enabled();
  }

  Receipt qualify(JsonNode query,Profile profile,Run delta,Run snapshot){
    try{
      check(enabled() && !TransactionSynchronizationManager.isActualTransactionActive());
      profile.validate();
      var refs=new HashSet<UUID>();
      for(var run:List.of(delta,snapshot)){
        check(run.inputs().size()<=10000 && "COMPLETE".equals(str(run.evidence(),"status"))
            && profile.profileHash().equals(str(run.evidence(),"profileHash"))
            && profile.scopeId().toString().equals(str(run.evidence(),"scopeId"))
            && run.event().at("/lot/scope").equals(query.get("scope"))
            && run.event().at("/lot/partitionKey").equals(query.get("partitionKey")));
        for(var item:run.inputs())refs.add(UUID.fromString(str(item.payload(),"rawObjectRef").substring(7)));
      }
      var pin=tx.execute(status->lock(query,profile,refs));
      for(var run:List.of(delta,snapshot))bind(pin.bundle(),pin.current(),run.event());
      var key=LotIntake.Scope.of(pin.outcome().get("lot"));
      // Re-read native RAW, provenance, execution refs and publication outside both short transactions.
      var verified=promotion.prepare(new LotPromotion.Claim(key,0,0,pin.bundle(),pin.outcome()));
      for(var run:List.of(delta,snapshot)){
        long bytes=0;
        for(var item:run.inputs()){
          var p=item.payload();
          check(key.source().equals(str(p.get("sourceIdentity"),"sourceId"))
              && key.ref().equals(str(p.get("contractRefs"),"bundleRef")));
          var payload=LotIntake.map(p);
          intake.validateApiEnvelope(payload);
          var raw=intake.sourceRaw(payload,LotIntake.map(p.get("sourceIdentity")));
          bytes=Math.addExact(bytes,raw.size());
          check(bytes<=67108864L && (raw.hash()+":"+raw.version()).equals(pin.rawPins().get(raw.id()))
              && intake.lotRaw(raw).equals(item.raw()));
        }
      }
      var base=new Base(pin.bundle(),pin.current(),pin.document(),verified.items(),pin.retired(),pin.external(),
          verified.publication());
      var receipt=new LotDeltaGraph(base,profile).compare(delta,snapshot);
      return tx.execute(status->{
        check(enabled() && pin.equals(lock(query,profile,refs)));
        return receipt;
      });
    }catch(RuntimeException denied){
      return Receipt.held("UNPROVEN_BASE_OR_AUTHORITY");
    }
  }

  private Pin lock(JsonNode query,Profile profile,Set<UUID> refs){
    var current=head.readHead(query); // joins this transaction, locks source and K
    var scope=current.get("scope");
    String tenant=str(scope,"tenant"),source=str(scope,"sourceId"),ref=str(scope,"bundleRef");
    var partition=LotIntake.Scope.partition(current);
    var bundle=head.installed(tenant,source,ref,null,null);
    String epoch=ApiQuarantineService.currentEpoch(db,tenant,source);
    check(epoch==null || epoch.equals(profile.epoch()));
    var row=db.sql("""
        select c.id,c.outcome::text,c.accepted,
          jsonb_build_object('stableKeys',g.document->'stableKeys','datatypes',g.document->'datatypes')::text as doc,
          v.generation
        from ouf_udp.lot_current g join ouf_udp.lot_candidate c on c.id=g.candidate_id
        join ouf_udp.lot_availability v on v.bundle_ref=c.bundle_ref
        where g.partition_id=:p and g.visible_hash=:h and c.bundle_ref=:r
          and not exists(select from ouf_udp.lot_candidate other where other.partition_id=:p
            and other.state in ('WAITING','READY','HELD'))
        for share of c,v
        """).param("p",partition).param("h",str(current,"visibleHash")).param("r",ref).query().singleRow();
    var required=new HashSet<>(refs);
    var deliveries=db.sql("select raw_id from ouf_udp.lot_delivery where candidate_id=:id")
        .param("id",row.get("id")).query(UUID.class).list();
    check(deliveries.size()==(Integer)row.get("accepted"));
    required.addAll(deliveries);
    var rawPins=new HashMap<UUID,String>();
    db.sql("""
        select l.lake_object_id,l.content_hash,l.state_version from ouf_udp.lake_object l
        where l.lake_object_id in (select value::uuid from jsonb_array_elements_text(cast(:refs as jsonb)))
          and l.tenant_id=:t and l.source_id=:s and l.tier='RAW' and l.access_label in ('OPEN','ANONYMOUS')
          and l.state in ('VERIFIED','COMPACTED')
        order by l.lake_object_id for share of l
        """).param("refs",JSON.valueToTree(required).toString()).param("t",tenant).param("s",source)
        .query((rs,i)->Map.entry(UUID.fromString(rs.getString(1)),rs.getString(2)+":"+rs.getLong(3)))
        .list().forEach(e->rawPins.put(e.getKey(),e.getValue()));
    check(rawPins.keySet().equals(required));
    var external=db.sql("""
        select k.key,k.value->>'urban',g.visible_hash from ouf_udp.lot_current g
          join ouf_udp.lot_candidate c on c.id=g.candidate_id
          cross join lateral jsonb_each(g.document->'stableKeys') k
        where g.partition_id<>:p and c.bundle_ref=:r and g.tenant_id=:t and g.source_id=:s
          and jsonb_exists(g.document->'objects',k.value->>'urban')
        order by g.visible_hash,k.key limit 10001
        """).param("p",partition).param("r",ref).param("t",tenant).param("s",source)
        .query((rs,i)->new External(rs.getString(1),UUID.fromString(rs.getString(2)),rs.getString(3))).list();
    var retired=db.sql("""
        select object_id from ouf_udp.lot_tombstone where partition_id=:p and type_code=:type limit 10001
        """).param("p",partition).param("type",str(scope,"typeCode")).query(String.class).list();
    check(external.size()<=10000 && retired.size()<=10000);
    return new Pin(current,bundle,read((String)row.get("outcome")),read((String)row.get("doc")),
        (Long)row.get("generation"),external,Set.copyOf(retired),rawPins);
  }
}
