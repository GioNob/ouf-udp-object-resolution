package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.authorization.ResourceContext;
import java.util.*;
import static it.comune.trieste.ouf.udp.ReferenceWire.*;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.sql.Types;
import org.springframework.transaction.support.TransactionTemplate;

/** Only the local, fenced part runs inside a transaction. Semantic is read before admission. */
record ReferenceRules(JdbcClient db,TransactionTemplate tx) {
  static final String CONFIG="ouf.onboarding.configuration.write";

  static ResourceContext resource(JsonNode binding){
    String source=str(binding,"sourceId");
    return new ResourceContext("source",source,str(binding,"tenant"),null,Map.of("module","UDP","sourceRef",source,
        "sourceMode","CSV","sourceState","APPROVED","jobRef",str(binding,"practiceRef"),
        "ruleId",str(binding,"ruleId"),"revision",binding.get("revision").asText()));
  }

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

  // A lookup has no delegated HUMAN receipt. Bind it to the recorded event or, before
  // first delivery, to the CSV practice already registered under the admitted tenant.
  String lookupSource(JsonNode q){
    return db.sql("""
        select source_id from ouf_udp.reference_event where event_id=:event and tenant_id=:tenant and source_id=:source
        union
        select source_id from ouf_udp.csv_source s where tenant=:tenant and source_id=:source
          and exists(select from ouf_udp.csv_comparison c where c.source=s.id)
        """).param("event",UUID.fromString(str(q,"eventId"))).param("tenant",str(q,"tenant"))
        .param("source",str(q,"sourceId")).query(String.class).optional()
        .orElseThrow(()->new ReferenceWire.Error(403,AUTH));
  }

  ObjectNode receipt(JsonNode q,String actor,boolean duplicate){
    return receipt(q,actor,duplicate,null);
  }
  ObjectNode receipt(JsonNode q,String actor,boolean duplicate,String keyId){
    boolean lookup=q.has("bodyHash");
    var b=lookup?q:q.get("binding");
    String digest=lookup?str(q,"bodyHash"):hash(q);
    String event=str(q,"eventId");
    var result=JSON.createObjectNode().put("eventId",event).put("bodyHash",digest);
    return db.sql("""
        select e.tenant_id,e.source_id,e.actor,e.body_hash,e.receipt_ref,e.rule_id,e.version,h.version,
          p.status,p.code,i.active->>'version',i.held,i.reason,i.pending->>'version',p.key_id
        from ouf_udp.reference_event e join ouf_udp.reference_head h using(tenant_id,rule_id)
        join ouf_udp.reference_plan p on p.event_id=e.event_id
        left join ouf_udp.lot_reference_install i on i.tenant_id=e.tenant_id and i.rule_id=e.rule_id
        where e.event_id=:id
        """).param("id",UUID.fromString(event)).query((rs,n)->{
          need(rs.getString(1).equals(str(b,"tenant")) && rs.getString(2).equals(str(b,"sourceId"))
              && (lookup || rs.getString(3).equals(actor)),403,AUTH);
          need(digest.equals(rs.getString(4)) && (keyId==null || keyId.equals(rs.getString(15))),409,"EVENT_CONFLICT");
          result.put("duplicate",duplicate).put("applied",true).put("receiptRef",rs.getString(5));
          long version=rs.getLong(7);
          String status=rs.getString(9),code=rs.getString(10),active=rs.getString(11);
          if(version!=rs.getLong(8))status="SUPERSEDED";
          else if("PREPARING".equals(status)){
            if(Long.toString(version).equals(rs.getString(14)) && rs.getString(13)!=null){
              status=State.installation(rs.getBoolean(12),rs.getString(13)).name();
              code="NEEDS_REVIEW".equals(status)?"REFERENCE_PROFILE_INVALID":"REFERENCE_INSTALL_WAIT";
            }else if(Long.toString(version).equals(active))status="ACTIVE";
          }
          var state=result.putObject("state").put("ruleId",rs.getString(6)).put("version",version);
          if(active==null)state.putNull("activeVersion");else state.put("activeVersion",Long.parseLong(active));
          state.put("status",status).put("code",code);
          return result;
        }).optional().orElseGet(()->lookup?result.put("status","ABSENT").putNull("state"):null);
  }

  ObjectNode accept(JsonNode e,JsonNode definition,ServingAuthorizationContext viewer,String policy,Runnable fresh,
                    ReferenceKeys.Selection selection){
    var b=e.get("binding");
    String tenant=str(b,"tenant"),source=str(b,"sourceId"),rule=str(b,"ruleId");
    long expected=b.get("expectedVersion").longValue();
    var event=UUID.fromString(str(e,"eventId"));
    boolean revoke="REVOKE".equals(str(e,"action"));
    need("HUMAN".equals(viewer.principalType()) && viewer.tenantId().equals(tenant),403,AUTH);
    need(revoke?selection==null:selection!=null && selection.keyId()!=null,403,AUTH);
    if(!revoke)profile(b.get("spec"),definition);
    return tx.execute(status->{
      lock(db,tenant);
      RuntimeIntakeAuthorization.beforeCommit(fresh);
      var known=receipt(e,viewer.subject(),true,revoke?null:selection.keyId());
      if(known!=null)return known;
      if(!revoke)need(!selection.targets().isEmpty(),412,"PREVIEW_CHANGED");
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
      // A replacement or revocation invalidates the prior lease immediately.
      db.sql("""
          update ouf_udp.lot_reference_install set fence=fence+1,pending=null,leased=false,
            held=false,reason=null,issue_opened=null,incident_scope=null,remote_started=false,
            active=case when :revoke then null else active end where tenant_id=:t and rule_id=:r
          """).param("revoke",revoke).param("t",tenant).param("r",rule).update();
      db.sql("insert into ouf_udp.reference_plan(event_id,status,automatic) values(:id,:state,:auto)")
          .param("id",event).param("auto",!revoke).param("state",revoke?"REVOKED":"WAITING_TARGET").update();
      if(!revoke)resolve(event,e,definition,selection);
      return receipt(e,viewer.subject(),false);
    });
  }

  record Partition(String id,String generation,JsonNode bundle,JsonNode identity,JsonNode declaration,String visibility){
    List<ReferenceKeys.Key> keys(){return ReferenceKeys.keys(bundle,identity,declaration);}
    ReferenceKeys.Key key(JsonNode spec,String keyId){
      var wanted=new ArrayList<String>();
      for(var c:spec.get("components"))wanted.add(str(c,"to"));
      var matches=keys().stream().filter(k->k.type().equals(spec.at("/target/type").textValue())
          && (keyId==null || keyId.equals(k.id())) && wanted.equals(k.properties())).toList();
      return matches.size()==1?matches.getFirst():null;
    }
  }
  List<Partition> partitions(String tenant,String source,String type){
    return partitions(db,tenant,source,type);
  }
  static List<Partition> partitions(JdbcClient db,String tenant,String source,String type){
    return db.sql("""
        select partition_id,visible_hash,bundle::text,partition_key,
          case when same_identity then identity_plan::text end,declaration::text,state_hash
        from ouf_udp.reference_key_publication p
        where tenant_id=:t and (cast(:s as text) is null or source_id=:s)
          and (cast(:type as text) is null or exists(select from ouf_udp.lot_object o
            where o.visible_hash=p.visible_hash and o.canonical_type=:type))
        """).param("t",tenant).param("s",source,Types.VARCHAR).param("type",type,Types.VARCHAR).query((rs,n)->{
          var bundle=read(rs.getString(3));
          var scope=bundle.get("scope");
          need(hash(List.of(tenant,str(scope,"sourceId"),str(scope,"typeCode"),rs.getString(4))).equals(rs.getString(1)),
              422,"COMPONENT_INVALID");
          return new Partition(rs.getString(1),rs.getString(2),bundle,rs.getString(5)==null?null:read(rs.getString(5)),
              rs.getString(6)==null?null:read(rs.getString(6)),rs.getString(7));
        }).list();
  }

  static String sourceType(JsonNode s,JsonNode definition){
    return str(definition,"INBOUND".equals(str(s,"direction"))?"range":"domain");
  }

  static String sourceProof(Partition p,String type,JsonNode spec){
    String node=ReferenceKeys.node(p.bundle,type);
    need(node!=null,422,"COMPONENT_INVALID");
    String role=p.identity==null?null:ReferenceKeys.role(p.identity,node);
    need(role!=null,422,"UNSTABLE_IDENTITY");
    var fields=new ArrayList<Object>();
    for(var c:spec.get("components")){
      var leaf=ReferenceKeys.material(p.bundle,node,str(c,"from"));
      need(leaf!=null,422,"COMPONENT_INVALID");
      fields.add(Arrays.asList(leaf.get("target"),leaf.get("reader"),leaf.get("dependsOn")));
    }
    return hash(List.of(p.id,type,role,fields));
  }

  private String continuity(JsonNode b,Partition p,String type){
    var spec=b.get("spec");
    var proof=sourceProof(p,type,spec);
    if(b.get("practiceRef").equals(p.bundle.get("onboardingVersionId"))){
      checkSource(b,p.bundle);
      return proof;
    }
    // Only APPLIED comparisons on this source can precede its current head.
    // CsvComparison.current already proved the unbroken base-generation chain.
    var original=db.sql("""
        select p.bundle::text,j.request::jsonb->'identityPlan' as plan
        from ouf_udp.csv_source s join ouf_udp.csv_comparison j on j.source=s.id
        join ouf_udp.csv_comparison head on head.source=s.id and head.generation=s.head
        join ouf_udp.lot_profile p on p.bundle_ref=j.publication
        where s.tenant=:t and s.source_id=:s and j.practice=:practice and j.revision=:rev
          and j.state='APPLIED' and j.seq<head.seq and head.publication=:publication
        """).param("t",str(b,"tenant")).param("s",str(b,"sourceId")).param("practice",UUID.fromString(str(b,"practiceRef")))
        .param("rev",b.get("revision").longValue()).param("publication",str(p.bundle.get("scope"),"bundleRef"))
        .query((rs,n)->new Partition(p.id,null,read(rs.getString(1)),read(rs.getString(2)),null,null))
        .optional().orElseThrow(()->new ReferenceWire.Error(412,"PREVIEW_CHANGED"));
    checkSource(b,original.bundle);
    need(proof.equals(sourceProof(original,type,spec)),412,"PREVIEW_CHANGED");
    return proof;
  }

  private static boolean matches(Partition p,JsonNode spec,JsonNode readers,String keyId){
    var key=p.key(spec,keyId);
    if(key==null)return false;
    if(readers==null || !readers.isArray())return true;
    if(readers.size()!=key.readers().size())return false;
    for(int i=0;i<readers.size();i++)
      if(!Objects.equals(ReferenceKeys.kind(readers.get(i).asText()),ReferenceKeys.kind(key.readers().get(i))))return false;
    return true;
  }

  // Used both at the final fence and by both directions of the graph reader.
  static boolean current(JdbcClient db,JsonNode plan){
    var b=plan.get("binding");
    var spec=b.get("spec");
    var target=spec.get("target");
    String tenant=str(b,"tenant"),type=str(plan,"sourceType");
    var from=partitions(db,tenant,str(b,"sourceId"),type);
    var to=partitions(db,tenant,target.get("sourceId").textValue(),str(target,"type")).stream()
        .filter(p->matches(p,spec,plan.path("sourceReaders"),plan.path("keyId").textValue())).toList();
    if(from.size()!=1 || to.size()!=1 || !from.getFirst().id.equals(plan.at("/rule/da").textValue())
        || !to.getFirst().id.equals(plan.at("/rule/a/elenco").textValue()))return false;
    try{
      return plan.hasNonNull("keyId")
          && sourceProof(from.getFirst(),type,spec).equals(plan.path("sourceProof").textValue());
    }catch(ReferenceWire.Error invalid){return false;}
  }

  enum State {
    WAITING_TARGET, PREPARING, NEEDS_REVIEW, REVOKED, WAITING;

    static State installation(boolean held,String reason){
      // A lookup can race the first worker cycle after an upgrade.
      return held && !"PAUSED_EXHAUSTED".equals(reason)?NEEDS_REVIEW:WAITING;
    }
  }

  void resolve(UUID event,JsonNode e,JsonNode d,ReferenceKeys.Selection selection){
    var b=e.get("binding");
    var s=b.get("spec");
    var t=s.get("target");
    String tenant=str(b,"tenant"),type=sourceType(s,d);
    var from=partitions(tenant,str(b,"sourceId"),type);
    var candidates=partitions(tenant,t.get("sourceId").textValue(),str(t,"type"));
    String proof=from.size()==1?continuity(b,from.getFirst(),type):null;
    var readers=JSON.createArrayNode();
    if(proof!=null){
      var bundle=from.getFirst().bundle;
      String node=ReferenceKeys.node(bundle,type);
      for(var c:s.get("components"))readers.add(ReferenceKeys.material(bundle,node,str(c,"from")).get("reader"));
    }
    var pin=db.sql("select key_id,source_proof from ouf_udp.reference_plan where event_id=:id for update")
        .param("id",event).query().singleRow();
    String key=selection==null?(String)pin.get("key_id"):selection.keyId();
    need(key!=null,412,"PREVIEW_CHANGED");
    var to=candidates.stream().filter(p->matches(p,s,proof==null?null:readers,key)).toList();
    if(selection!=null){
      // Recheck the authorized generation under the publication fence, including the first delivery.
      need(to.stream().anyMatch(p->selection.targets().contains(hash(Arrays.asList(p.generation,p.visibility,key)))),
          412,"PREVIEW_CHANGED");
    }
    if(t.hasNonNull("sourceId") && !candidates.isEmpty() && to.isEmpty())
      throw new ReferenceWire.Error(412,"PREVIEW_CHANGED");
    need(proof==null || pin.get("source_proof")==null || proof.equals(pin.get("source_proof")),412,"PREVIEW_CHANGED");
    State state;
    ObjectNode plan=null;
    if(from.size()>1 || to.size()>1)state=State.NEEDS_REVIEW;
    else if(from.isEmpty() || to.isEmpty())state=State.WAITING_TARGET;
    else{
      state=State.PREPARING;
      plan=translate(e,d,from.getFirst(),to.getFirst(),key);
    }
    db.sql("""
        update ouf_udp.reference_plan set status=:state,spec=cast(:spec as jsonb),checked_no=change_no,
          key_id=coalesce(key_id,:key),source_proof=coalesce(source_proof,:proof),
          due=clock_timestamp()+interval '15 minutes',retry_since=null,issue_opened=null,attempts=0,code=null
        where event_id=:id
        """).param("state",state.name()).param("spec",plan==null?null:plan.toString(),Types.VARCHAR)
        .param("key",key).param("proof",proof,Types.VARCHAR).param("id",event).update();
    if(plan==null){
      withdraw(tenant,str(b,"ruleId"));
      return;
    }
    // A changed generation or the periodic local sweep also checks whether
    // Semantic still publishes this revision. Reuse the completed page cursors.
    db.sql("""
        update ouf_udp.lot_reference_install set pending=active,leased=false,fence=fence+1,
          due=clock_timestamp()
        where tenant_id=:t and rule_id=:r and active=cast(:spec as jsonb) and pending is null and not held
        """).param("t",tenant).param("r",str(b,"ruleId")).param("spec",plan.toString()).update();
    db.sql("""
        update ouf_udp.lot_reference_install set
          deadline=deadline+(clock_timestamp()-waiting_since),
          retry_since=retry_since+(clock_timestamp()-waiting_since),waiting_since=null
        where tenant_id=:t and rule_id=:r and waiting_since is not null and pending=cast(:spec as jsonb)
        """).param("t",tenant).param("r",str(b,"ruleId")).param("spec",plan.toString()).update();
  }

  void withdraw(String tenant,String rule){
    db.sql("""
        update ouf_udp.lot_reference_install set fence=fence+1,active=null,leased=false,
          waiting_since=coalesce(waiting_since,clock_timestamp())
        where tenant_id=:t and rule_id=:r
        """).param("t",tenant).param("r",rule).update();
  }

  static void checkSource(JsonNode b,JsonNode bundle){
    need(b.get("configurationHash").equals(bundle.get("configurationHash"))
        && b.get("practiceRef").equals(bundle.get("onboardingVersionId"))
        && b.get("revision").equals(bundle.at("/model/revision")),412,"PREVIEW_CHANGED");
  }

  // This independent queue never blocks the publisher or the ordinary index worker.
  void resume(){
    var due=db.sql("""
        select p.event_id,h.tenant_id,h.rule_id,p.attempts,p.change_no from ouf_udp.reference_plan p join ouf_udp.reference_head h using(event_id)
        where p.automatic and p.due<=clock_timestamp()
        order by p.due,p.event_id limit 8
        """).query().listOfRows();
    for(var row:due){
      UUID id=(UUID)row.get("event_id");
      try{
        tx.executeWithoutResult(status->{
          lock(db,(String)row.get("tenant_id"));
          db.sql("""
              select payload::text,definition::text from ouf_udp.reference_head join ouf_udp.reference_plan using(event_id)
              where event_id=:id and automatic and due<=clock_timestamp() for update of reference_plan
              """).param("id",id).query((rs,n)->List.of(read(rs.getString(1)),read(rs.getString(2)))).optional()
              .ifPresent(pair->resolve(id,pair.getFirst(),pair.getLast(),null));
        });
      }catch(RuntimeException failure){
        boolean invalid=failure instanceof ReferenceWire.Error error && error.status<500;
        tx.executeWithoutResult(status->{
          int changed=db.sql("""
            update ouf_udp.reference_plan set automatic=:auto,attempts=attempts+1,retry_since=coalesce(retry_since,clock_timestamp()),
              status=:state,code=:code,due=case when retry_since<=clock_timestamp()-interval '24 hours'
                then greatest(:due,clock_timestamp()+interval '900 seconds') else :due end,
              issue_opened=case when attempts>=127 or retry_since<=clock_timestamp()-interval '24 hours'
                then coalesce(issue_opened,clock_timestamp()) else issue_opened end
            where event_id=:id and attempts=:a and change_no=:no and automatic and due<=clock_timestamp()
              and exists(select from ouf_udp.reference_head where event_id=:id)
            """).param("id",id).param("a",row.get("attempts")).param("auto",!invalid)
            .param("no",row.get("change_no")).param("state",invalid?"NEEDS_REVIEW":"WAITING")
            .param("code",invalid?failure.getMessage():"REFERENCE_INSTALL_WAIT")
            .param("due",LotRetry.next((int)row.get("attempts")+1,failure)).update();
          if(changed==1 && invalid)withdraw((String)row.get("tenant_id"),(String)row.get("rule_id"));
        });
      }
    }
  }

  static String decisionCompatibility(JsonNode plan){
    return hash(List.of(str(plan,"compatibilityHash"),str(plan,"keyId"),str(plan,"sourceProof")));
  }

  static ObjectNode translate(JsonNode e,JsonNode d,Partition from,Partition to,String keyId){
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
    var offered=to.key(s,keyId);
    need(offered!=null,422,"COMPONENT_INVALID");
    String sourceType=str(plan,"sourceType");
    plan.put("keyId",offered.id()).put("sourceProof",sourceProof(from,sourceType,s));
    var readers=plan.putArray("sourceReaders");
    plan.set("targetReaders",JSON.valueToTree(offered.readers()));
    String node=ReferenceKeys.node(from.bundle,sourceType);
    var fromSet=new HashSet<String>();
    var toSet=new HashSet<String>();
    for(var c:s.get("components")){
      String a=str(c,"from"),z=str(c,"to");
      var leaf=ReferenceKeys.material(from.bundle,node,a);
      String reader=str(leaf,"reader");
      need(ReferenceKeys.kind(reader).equals(ReferenceKeys.kind(offered.readers().get(readers.size())))
          && fromSet.add(a) && toSet.add(z),422,"COMPONENT_INVALID");
      readers.add(reader);
      columns.add(a);fields.add(z);
      pairs.addObject().put("from",a).put("to",z);
    }
    plan.put("compatibilityHash",hash(compatibility));
    plan.set("binding",b);
    LotReferenceIndex.parse(plan);
    return plan;
  }
}
