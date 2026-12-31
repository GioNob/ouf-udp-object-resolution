package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.Types;
import java.util.*;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** Immutable owner exports from module configuration. No serving request can supply an event.
 * Missing entries are not revocations: the owner sends a newer, inactive rule. */
@Component
final class LotReferenceFeed {
  private static final org.slf4j.Logger LOG=LoggerFactory.getLogger(LotReferenceFeed.class);
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final String configuration;
  private final boolean enabled;
  private final boolean onboarding;
  private final LotWorkerCycle worker=new LotWorkerCycle(LotReferenceInstallation.class);
  @org.springframework.beans.factory.annotation.Autowired(required=false)
  private PublishedRuntimeConfiguration gateway;
  private boolean loaded;
  private int rejected;
  private String previous;

  LotReferenceFeed(JdbcClient db,TransactionTemplate tx,Environment env){
    this.db=db;
    this.tx=tx;
    enabled=env.getProperty("ouf.udp.deferred-visibility.enabled",Boolean.class,false)
        && env.getProperty("ouf.udp.references.enabled",Boolean.class,true);
    onboarding=env.getProperty("ouf.udp.references.onboarding-enabled",Boolean.class,false);
    configuration=env.getProperty("ouf.udp.references.configuration","");
    LOG.info("UDP_LOT_REFERENCES state={} csvPaths={}",enabled?"STARTING":"DISABLED",
        env.getProperty("ouf.udp.links-choice",Boolean.class,false));
  }

  @Scheduled(fixedDelayString="${ouf.udp.execution.poll-delay-ms:1000}",
             initialDelayString="${ouf.udp.execution.initial-delay-ms:1000}")
  void tick(){
    if(!enabled)return;
    worker.run(()->{
      if(!loaded){
        if(!configuration.isBlank()){
          JsonNode config;
          try{
            config=read(configuration);
            check(config.path("events").isArray());
          }catch(IllegalArgumentException malformed){
            LOG.warn("UDP_LOT_REFERENCES feed=BLOCKED reason=INVALID_CONFIGURATION");
            config=JSON.createObjectNode();
            rejected=1;
          }
          var input=config;
          for(var event:input.path("events")){
            try{tx.executeWithoutResult(status->accept(input,event));}
            catch(RuntimeException failure){
              if(LotRetry.of(failure).temporary())throw failure;
              rejected++;
              LOG.warn("UDP_LOT_REFERENCE_INPUT_REJECTED reason={}",LotRetry.of(failure).reason());
            }
          }
        }
        loaded=true;
      }
      new LotReferenceInstallation(db,tx,plan->{
        if(!onboarding || gateway==null)throw PublicationAccessFailure.network();
        var spec=plan.at("/binding/spec");
        ReferenceWire.profile(spec,gateway.referenceDefinition(spec));
      }).advance();
      var counts=db.sql("""
          select count(*) received,count(*) filter(where active#>>'{rule,attiva}'='true') active,
            count(*) filter(where pending is not null and not held) preparing,
            count(*) filter(where held) blocked,
            count(*) filter(where pending is not null and not held and reason is not null) waiting,
            count(*) filter(where issue_opened is not null) affected,
            (select count(*) from ouf_udp.reference_install_impact) incidents
          from ouf_udp.lot_reference_install
          """).query().singleRow().toString();
      if(!counts.equals(previous))LOG.info("UDP_LOT_REFERENCES {} rejectedInputs={}",counts,rejected);
      previous=counts;
    });
  }

  private static String partition(JsonNode config,JsonNode ref){
    String tenant=str(config,"tenant"),name=str(ref,"elenco");
    check(tenant.equals(str(ref,"ente")));
    String result=null;
    for(var list:config.path("lists")){
      if(!tenant.equals(str(list,"ente")) || !name.equals(str(list,"elenco")))continue;
      check(result==null);
      result=hash(List.of(tenant,str(list,"sourceId"),str(list,"typeCode"),str(list,"partitionKey")));
    }
    check(result!=null);
    return result;
  }

  static ObjectNode rule(JsonNode config,JsonNode event){
    ObjectNode rule=event.deepCopy();
    rule.put("da",partition(config,event.path("da")));
    rule.withObject("/a").put("elenco",partition(config,event.path("a")));
    check(event.path("attiva").isBoolean() && Set.of("ouf","ontopia").contains(str(event,"provenienza")));
    return rule;
  }

  private static long version(JsonNode event,String field){
    var n=event.path(field);
    check(n.isIntegralNumber() && n.canConvertToLong() && n.longValue()>0);
    return n.longValue();
  }

  void accept(JsonNode config,JsonNode event){
    String tenant=str(config,"tenant"),kind=str(event,"e"),ref=str(event,"decisionRef");
    if("decidi".equals(kind)){
      decision(config,event,tenant,ref);
      return;
    }
    check(Set.of("regola","tipo").contains(kind));
    boolean isRule=kind.equals("regola");
    String name=isRule?str(event,"id"):partition(config,event);
    JsonNode definition=isRule?rule(config,event):event;
    if(isRule){
      var spec=JSON.createObjectNode().put("id",name);
      spec.set("rule",definition);
      LotReferenceIndex.parse(spec);
    }else{
      str(event,"tipo");
      check(event.path("chiavi").isObject());
      for(var key:event.get("chiavi")){
        LotReferences.Mode.valueOf(str(key,"confronto"));
        check(key.path("campi").isArray() && !key.get("campi").isEmpty());
      }
    }
    // A replay must match the complete immutable input, including the authorization reference.
    var q=db.sql("""
        insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
        values(:t,:k,:n,:v,cast(:d as jsonb),:ref) on conflict do nothing
        """).param("t",tenant).param("k",kind).param("n",name).param("v",version(event,"versione"))
        .param("d",definition.toString()).param("ref",ref);
    if(q.update()==0)check(db.sql("""
        select exists(select from ouf_udp.lot_reference_definition where tenant_id=:t and kind=:k and name=:n
          and version=:v and definition=cast(:d as jsonb) and decision_ref=:ref)
        """).param("t",tenant).param("k",kind).param("n",name).param("v",version(event,"versione"))
        .param("d",definition.toString()).param("ref",ref).query(Boolean.class).single());
  }

  record End(String list,UUID id){}
  private static End end(JsonNode config,JsonNode tuple){
    check(tuple.isArray() && tuple.size()==3);
    String list=partition(config,JSON.createObjectNode().put("ente",tuple.get(0).asText()).put("elenco",tuple.get(1).asText()));
    return new End(list,UUID.fromString(tuple.get(2).asText()));
  }

  /** A UUID from a one-off delivery alone is not evidence that a choice
   * can be carried across versions. Require the persistent CSV registry or
   * a lifecycle-managed root and an unbroken model identity. */
  boolean stable(String tenant,End end){
    return db.sql("""
        select exists(select from ouf_udp.lot_reference_input o
          join ouf_udp.lot_generation g using(visible_hash)
          join ouf_udp.lot_candidate c on c.id=g.candidate_id and c.state='PROMOTED'
          join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref
          where o.urban_object_id=:id and g.partition_id=:list and p.tenant_id=:tenant and not p.revoked
            and not exists(select from ouf_udp.lot_model m where m.bundle_ref=c.bundle_ref and not m.same_identity)
            and (exists(select from ouf_udp.csv_identity i where i.object_id=o.urban_object_id)
              or exists(select from ouf_udp.lot_delivery d where d.candidate_id=c.id
                and d.handoff_id=o.reference_input->>'handoffId' and d.source_clock is not null)))
        """).param("tenant",tenant).param("id",end.id).param("list",end.list).query(Boolean.class).single();
  }

  private void decision(JsonNode config,JsonNode event,String tenant,String ref){
    check(event.path("testo").isArray() && !event.get("testo").isEmpty() && event.has("scelta"));
    var origin=end(config,event.get("chi"));
    var target=event.get("scelta").isNull()?new End(null,null):end(config,event.get("scelta"));
    var rule=str(event,"regola");
    var actor=str(event,"actor");
    approve(tenant,rule,origin,event.get("testo"),version(event,"numero"),target,actor,ref);
  }

  static String evidence(String tenant,String rule,End origin,JsonNode original,long number,End target){
    return hash(Arrays.asList(tenant,rule,origin.list,origin.id.toString(),original,number,
        target.list,Objects.toString(target.id,null)));
  }

  void approve(String tenant,String rule,End origin,JsonNode original,long number,End target,String actor,String ref){
    approve(tenant,rule,origin,original,number,target,actor,ref,null);
  }
  void approve(String tenant,String rule,End origin,JsonNode original,long number,End target,String actor,String ref,
               String compatibility){
    var text=original.toString();
    // Configuration transports an approval. It cannot confer HUMAN authority.
    var digest=evidence(tenant,rule,origin,original,number,target);
    var capability=db.sql("""
        select capability from ouf_udp.governance_audit
          where audit_id=:ref and actor_type='HUMAN' and actor_subject=:actor and tenant_id=:tenant
            and action='LOT_REFERENCE_DECISION' and outcome='APPROVED' and evidence_hash=:digest
        """).param("ref",UUID.fromString(ref)).param("actor",actor).param("tenant",tenant)
        .param("digest",digest).query(String.class).optional();
    // Historical approvals retain their original capability. No override is granted here.
    check(capability.filter(Set.of(ReferenceDoubts.DECIDE,"authority.override")::contains).isPresent());
    check(stable(tenant,origin) && (target.id==null || stable(tenant,target)));
    java.util.function.UnaryOperator<JdbcClient.StatementSpec> bind=q->q.param("t",tenant).param("rule",rule)
        .param("list",origin.list).param("id",origin.id).param("text",text).param("v",number)
        .param("dest",target.list,Types.VARCHAR).param("target",target.id,Types.OTHER)
        .param("actor",actor).param("ref",ref).param("compat",compatibility,Types.VARCHAR);
    if(bind.apply(db.sql("""
        insert into ouf_udp.lot_reference_decision(tenant_id,rule_id,origin_list,origin,original,version,target_list,target,actor,decision_ref,compatibility_hash)
        values(:t,:rule,:list,:id,cast(:text as jsonb),:v,:dest,:target,:actor,:ref,:compat) on conflict do nothing
        """)).update()==0)check(bind.apply(db.sql("""
        select exists(select from ouf_udp.lot_reference_decision where tenant_id=:t and rule_id=:rule and origin_list=:list
          and origin=:id and original=cast(:text as jsonb) and version=:v and target_list is not distinct from :dest
          and target is not distinct from :target and actor=:actor and decision_ref=:ref and compatibility_hash is not distinct from :compat)
        """)).query(Boolean.class).single());
  }
}
