package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import static it.comune.trieste.ouf.udp.ReferenceWire.*;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.sql.Types;
import org.springframework.transaction.support.TransactionTemplate;

/** Only the local, fenced part runs inside a transaction. Semantic is read before admission. */
record ReferenceRules(JdbcClient db,TransactionTemplate tx) {
  static final String CONFIG="ouf.onboarding.configuration.write";

  static void lock(JdbcClient db,String tenant){
    need(db.sql("select pg_try_advisory_xact_lock("+LotReferenceInstallation.LOCK+")")
        .param("tenant",tenant).query(Boolean.class).single(),503,"INSTALL_WAIT");
  }

  static void audit(JdbcClient db,UUID ref,ServingAuthorizationContext viewer,String action,String capability,
                    String policy,String reason,String correlation,String evidence){
    db.sql("""
        insert into ouf_udp.governance_audit(audit_id,action,outcome,actor_type,actor_subject,tenant_id,
          capability,authorization_decision_ref,reason,correlation_id,evidence_hash)
        values(:ref,:action,'APPROVED','HUMAN',:actor,:t,:cap,:policy,:reason,:corr,:hash)
        """).param("ref",ref).param("action",action).param("actor",viewer.subject()).param("t",viewer.tenantId())
        .param("cap",capability).param("policy",policy).param("reason",reason).param("corr",correlation)
        .param("hash",evidence).update();
  }

  ObjectNode receipt(JsonNode q,String actor,boolean duplicate){
    boolean lookup=q.has("bodyHash");
    var b=lookup?q:q.get("binding");
    String digest=lookup?str(q,"bodyHash"):hash(q);
    String event=str(q,"eventId");
    var result=JSON.createObjectNode().put("eventId",event).put("bodyHash",digest);
    return db.sql("""
        select e.tenant_id,e.source_id,e.actor,e.body_hash,e.receipt_ref,e.rule_id,e.version,h.version,
          p.status,p.code,i.active->>'version',i.held,i.reason,i.pending->>'version'
        from ouf_udp.reference_event e join ouf_udp.reference_head h using(tenant_id,rule_id)
        join ouf_udp.reference_plan p on p.event_id=e.event_id
        left join ouf_udp.lot_reference_install i on i.tenant_id=e.tenant_id and i.rule_id=e.rule_id
        where e.event_id=:id
        """).param("id",UUID.fromString(event)).query((rs,n)->{
          need(rs.getString(1).equals(str(b,"tenant")) && rs.getString(2).equals(str(b,"sourceId"))
              && (lookup || rs.getString(3).equals(actor)),403,AUTH);
          need(digest.equals(rs.getString(4)),409,"EVENT_CONFLICT");
          result.put("duplicate",duplicate).put("applied",true).put("receiptRef",rs.getString(5));
          long version=rs.getLong(7);
          String status=rs.getString(9),code=rs.getString(10),active=rs.getString(11);
          if(version!=rs.getLong(8))status="SUPERSEDED";
          else if("PREPARING".equals(status)){
            if(Long.toString(version).equals(active))status="ACTIVE";
            else if(Long.toString(version).equals(rs.getString(14)) && rs.getString(13)!=null){
              status=rs.getBoolean(12)?"NEEDS_REVIEW":"WAITING";
              code=rs.getBoolean(12)?"REFERENCE_PROFILE_INVALID":"REFERENCE_INSTALL_WAIT";
            }
          }
          var state=result.putObject("state").put("ruleId",rs.getString(6)).put("version",version);
          if(active==null)state.putNull("activeVersion");else state.put("activeVersion",Long.parseLong(active));
          state.put("status",status).put("code",code);
          return result;
        }).optional().orElseGet(()->lookup?result.put("status","ABSENT").putNull("state"):null);
  }

  ObjectNode accept(JsonNode e,JsonNode definition,ServingAuthorizationContext viewer,String policy,Runnable fresh){
    var b=e.get("binding");
    String tenant=str(b,"tenant"),source=str(b,"sourceId"),rule=str(b,"ruleId");
    long expected=b.get("expectedVersion").longValue();
    var event=UUID.fromString(str(e,"eventId"));
    boolean revoke="REVOKE".equals(str(e,"action"));
    need("HUMAN".equals(viewer.principalType()) && viewer.tenantId().equals(tenant),403,AUTH);
    if(!revoke)profile(b.get("spec"),definition);
    return tx.execute(status->{
      lock(db,tenant);
      RuntimeIntakeAuthorization.beforeCommit(fresh);
      var known=receipt(e,viewer.subject(),true);
      if(known!=null)return known;
      var previous=db.sql("""
          select source_id,version from ouf_udp.reference_head where tenant_id=:t and rule_id=:r
          """).param("t",tenant).param("r",rule).query().listOfRows().stream().findFirst();
      need(!db.sql("""
          select exists(select from ouf_udp.lot_reference_definition where tenant_id=:t and kind='regola' and name=:r)
          """).param("t",tenant).param("r",rule).query(Boolean.class).single(),409,"VERSION_CONFLICT");
      need(previous.isEmpty()?expected==0 && !revoke:
          source.equals(previous.get().get("source_id")) && expected==(long)previous.get().get("version"),409,"VERSION_CONFLICT");
      var ref=UUID.randomUUID();
      int inserted=db.sql("""
          insert into ouf_udp.reference_event(event_id,receipt_ref,tenant_id,source_id,rule_id,version,body_hash,actor,payload,definition)
          values(:id,:ref,:t,:s,:r,:v,:h,:a,cast(:e as jsonb),cast(:d as jsonb)) on conflict do nothing
          """).param("id",event).param("ref",ref).param("t",tenant).param("s",source).param("r",rule)
          .param("v",expected+1).param("h",hash(e)).param("a",viewer.subject()).param("e",e.toString())
          .param("d",definition==null?null:definition.toString(),Types.VARCHAR).update();
      need(inserted==1,409,"EVENT_CONFLICT");
      audit(db,ref,viewer,"LOT_REFERENCE_BINDING",CONFIG,policy,str(e,"action"),viewer.correlationId(),
          hash(List.of(tenant,source,b.get("practiceRef"),b.get("revision"),rule,expected,e.get("action"),
              hash(b),e.get("previewHash"),e.get("decisionRef"))));
      // Cancel the prior lease immediately, including when a new target does not exist yet.
      db.sql("""
          update ouf_udp.lot_reference_install set fence=fence+1,pending=null,
            active=case when :revoke then null else active end where tenant_id=:t and rule_id=:r
          """).param("revoke",revoke).param("t",tenant).param("r",rule).update();
      db.sql("insert into ouf_udp.reference_plan(event_id,status) values(:id,:state)")
          .param("id",event).param("state",revoke?"REVOKED":"WAITING_TARGET").update();
      if(!revoke)resolve(event,e,definition);
      return receipt(e,viewer.subject(),false);
    });
  }

  record Partition(String id,String generation,JsonNode bundle){}
  List<Partition> partitions(String tenant,String source,String type){
    return partitions(db,tenant,source,type);
  }
  static List<Partition> partitions(JdbcClient db,String tenant,String source,String type){
    return db.sql("""
        select g.partition_id,g.visible_hash,p.bundle::text,c.lot->>'partitionKey'
        from ouf_udp.lot_current g join ouf_udp.lot_candidate c on c.id=g.candidate_id
        join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref
        where g.tenant_id=:t and (cast(:s as text) is null or g.source_id=:s)
          and not p.revoked and exists(select from ouf_udp.lot_object o
            where o.visible_hash=g.visible_hash and o.canonical_type=:type)
        order by g.partition_id limit 2
        """).param("t",tenant).param("s",source,Types.VARCHAR).param("type",type).query((rs,n)->{
          var bundle=read(rs.getString(3));
          var scope=bundle.get("scope");
          need(hash(List.of(tenant,str(scope,"sourceId"),str(scope,"typeCode"),rs.getString(4))).equals(rs.getString(1)),
              422,"COMPONENT_INVALID");
          return new Partition(rs.getString(1),rs.getString(2),bundle);
        }).list();
  }

  void resolve(UUID event,JsonNode e,JsonNode d){
    var b=e.get("binding");
    var s=b.get("spec");
    var t=s.get("target");
    var tenant=str(b,"tenant");
    var from=partitions(tenant,str(b,"sourceId"),str(d,"INBOUND".equals(str(s,"direction"))?"range":"domain"));
    var to=partitions(tenant,t.get("sourceId").textValue(),str(t,"type"));
    if(from.size()==1)checkSource(b,from.getFirst().bundle);
    String state="PREPARING";
    ObjectNode plan=null;
    if(from.size()>1 || to.size()>1)state="NEEDS_REVIEW";
    else if(from.isEmpty() || to.isEmpty())state="WAITING_TARGET";
    else plan=translate(e,d,from.getFirst(),to.getFirst());
    db.sql("""
        update ouf_udp.reference_plan set status=:state,spec=cast(:spec as jsonb),
          due=clock_timestamp()+interval '5 seconds',retry_since=null,issue_opened=null,attempts=0,code=null
        where event_id=:id
        """).param("state",state).param("spec",plan==null?null:plan.toString(),Types.VARCHAR).param("id",event).update();
  }

  static void checkSource(JsonNode b,JsonNode bundle){
    need(b.get("configurationHash").equals(bundle.get("configurationHash"))
        && b.get("practiceRef").equals(bundle.get("onboardingVersionId"))
        && b.get("revision").equals(bundle.at("/model/revision")),412,"PREVIEW_CHANGED");
  }

  // This independent queue never blocks the publisher or the ordinary index worker.
  void resume(){
    var due=db.sql("""
        select p.event_id,h.tenant_id,p.attempts from ouf_udp.reference_plan p join ouf_udp.reference_head h using(event_id)
        where p.status in ('WAITING_TARGET','WAITING') and p.due<=clock_timestamp()
        order by p.due,p.event_id limit 8
        """).query().listOfRows();
    for(var row:due){
      UUID id=(UUID)row.get("event_id");
      try{
        tx.executeWithoutResult(status->{
          lock(db,(String)row.get("tenant_id"));
          db.sql("""
              select payload::text,definition::text from ouf_udp.reference_head join ouf_udp.reference_plan using(event_id)
              where event_id=:id and status in ('WAITING_TARGET','WAITING') and due<=clock_timestamp()
              """).param("id",id).query((rs,n)->List.of(read(rs.getString(1)),read(rs.getString(2)))).optional()
              .ifPresent(pair->resolve(id,pair.getFirst(),pair.getLast()));
        });
      }catch(RuntimeException failure){
        boolean invalid=failure instanceof ReferenceWire.Error error && error.status<500;
        db.sql("""
            update ouf_udp.reference_plan set attempts=attempts+1,retry_since=coalesce(retry_since,clock_timestamp()),
              status=:state,code=:code,due=case when retry_since<=clock_timestamp()-interval '24 hours'
                then greatest(:due,clock_timestamp()+interval '900 seconds') else :due end,
              issue_opened=case when attempts>=127 or retry_since<=clock_timestamp()-interval '24 hours'
                then coalesce(issue_opened,clock_timestamp()) else issue_opened end
            where event_id=:id and attempts=:a and status in ('WAITING_TARGET','WAITING') and due<=clock_timestamp()
            """).param("id",id).param("a",row.get("attempts")).param("state",invalid?"NEEDS_REVIEW":"WAITING")
            .param("code",invalid?failure.getMessage():"REFERENCE_INSTALL_WAIT")
            .param("due",LotRetry.next((int)row.get("attempts")+1,failure)).update();
      }
    }
  }

  // One file can describe objects of several classes. A column of another class would install a rule that never links anything.
  private static Set<String> fields(JsonNode bundle,String type){
    var nodes=new HashSet<String>();
    for(var p:bundle.path("projections"))if(type.equals(p.path("classIri").textValue()))nodes.add(str(p,"node"));
    var fields=new HashSet<String>();
    for(var leaf:bundle.path("include")){
      var target=leaf.path("target");
      if(target.hasNonNull("propertyIri") && nodes.contains(target.path("node").textValue()))fields.add(str(target,"propertyIri"));
    }
    return fields;
  }

  static ObjectNode translate(JsonNode e,JsonNode d,Partition from,Partition to){
    var b=e.get("binding");
    var s=b.get("spec");
    var profile=profile(s,d);
    String id=str(b,"ruleId"),key=str(s,"profileId"),type=str(s.get("target"),"type");
    long version=b.get("expectedVersion").longValue()+1;
    var plan=JSON.createObjectNode().put("tenant",str(b,"tenant")).put("id",id).put("version",version)
        .put("typeVersion",s.get("definitionVersion").longValue())
        .put("sourceType",str(d,"INBOUND".equals(str(s,"direction"))?"range":"domain"));
    var rule=plan.putObject("rule").put("e","regola").put("id",id).put("versione",version).put("attiva",true)
        .put("da",from.id).put("relazione",str(d,"iri")).put("inversa",str(d,"inverseIri"))
        .put("verso","INBOUND".equals(str(s,"direction"))?"inverso":"diretto")
        .put("provenienza",str(d,"origin")).put("decisionRef",str(e,"decisionRef"));
    rule.set("max_a",d.get("maxOut"));rule.set("max_da",d.get("maxIn"));
    rule.set("separatore",s.get("separator"));rule.set("segnaposto",s.get("placeholders"));
    rule.putObject("a").put("elenco",to.id).put("tipo",type).put("chiave",key);
    var ext=rule.putObject("profilo");
    ext.set("modi",profile.get("modes"));ext.set("referenceProfile",profile);
    var decl=plan.putObject("declaration").put("e","tipo").put("tipo",type).put("elenco",to.id);
    var fields=decl.putObject("chiavi").putObject(key).put("confronto",profile.at("/modes/0").asText()).putArray("campi");
    var columns=rule.putArray("colonne");
    var compatibility=JSON.createObjectNode().put("sourceId",str(b,"sourceId"));
    for(var k:List.of("definitionId","direction","target","separator","placeholders","visibility","precisionConfirmed"))
      compatibility.set(k,s.get(k));
    for(var k:List.of("domain","range","maxOut","maxIn"))compatibility.set(k,d.get(k));
    compatibility.set("profile",profile);
    var pairs=compatibility.putArray("componentProperties");
    var sourceFields=fields(from.bundle,str(plan,"sourceType"));
    var targetFields=fields(to.bundle,type);
    var fromSet=new HashSet<String>();
    var toSet=new HashSet<String>();
    for(var c:s.get("components")){
      String a=str(c,"from"),z=str(c,"to");
      need(sourceFields.contains(a) && targetFields.contains(z) && fromSet.add(a) && toSet.add(z),422,"COMPONENT_INVALID");
      columns.add(a);fields.add(z);
      pairs.addObject().put("from",a).put("to",z);
    }
    plan.put("compatibilityHash",hash(compatibility));
    plan.set("binding",b);
    LotReferenceIndex.parse(plan);
    return plan;
  }
}
