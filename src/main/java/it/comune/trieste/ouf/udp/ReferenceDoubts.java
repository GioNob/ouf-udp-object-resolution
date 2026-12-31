package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import static it.comune.trieste.ouf.udp.ReferenceWire.*;
import org.springframework.jdbc.core.simple.JdbcClient;

import static it.comune.trieste.ouf.udp.LotReferenceFeed.End;
import it.comune.trieste.ouf.authorization.*;
import java.time.*;
import java.nio.charset.StandardCharsets;

/** A page is an index into a private, actor-bound snapshot, never a bearer permission. */
record ReferenceDoubts(JdbcClient db,LotServing lots,LotReferenceFeed feed,ServingAuthorizationContext viewer) {
  static final String READ="reference.doubt.read",DECIDE="reference.doubt.decide";
  static final String FAMILY="LOT_REFERENCE_DECISION";
  static final int MIB=1024*1024;
  String tenant(){return viewer.tenantId();}

  static final class Group {
    final JsonNode spec;
    final ObjectNode key;
    final SortedMap<String,Long> occurrences=new TreeMap<>();
    final List<LotReferences.Obj> candidates;
    boolean complete;

    Group(LotReferenceReader.Doubt doubt){
      spec=doubt.spec();
      var proof=doubt.proof();
      var index=LotReferenceIndex.parse(spec);
      var tuple=JSON.<JsonNode>valueToTree(proof.text());
      var projected=index.plan().project(proof.text(),false);
      candidates=doubt.candidates().stream().distinct().sorted(Comparator.comparing(LotReferences.Obj::list)
          .thenComparing(o->o.id().toString())).toList();
      complete=doubt.complete();
      key=JSON.createObjectNode().put("tenant",str(spec,"tenant")).put("ruleId",proof.rule())
          .put("ruleVersion",spec.get("version").longValue())
          .put("definitionVersion",spec.at("/binding/spec/definitionVersion").longValue())
          .put("originPartition",proof.origin().list()).put("targetPartition",index.plan().rule().to())
          .put("reason",doubt.reason());
      key.set("originalTuple",tuple);
      key.set("canonicalKey",JSON.valueToTree(projected==null?null:projected.key()));
      key.put("candidateSetHash",hash(candidates.stream().map(o->List.of(o.list(),o.id().toString())).toList()));
      key.put("generationSetHash",hash(Arrays.asList(doubt.sourceGeneration(),doubt.targetGeneration())));
      add(doubt);
    }
    void add(LotReferenceReader.Doubt d){
      occurrences.put(d.proof().origin().id().toString(),d.revision());
      complete&=d.complete();
    }
    String digest(){return hash(List.of(key,occurrences));}
    String rule(){return str(key,"ruleId");}
    String source(){return spec.at("/binding/sourceId").asText();}
    String origin(){return str(key,"originPartition");}
    ObjectNode item(){
      var result=JSON.createObjectNode().put("groupId",UUID.randomUUID().toString()).put("version",1)
          .put("groupHash",digest()).put("ruleId",rule()).put("ruleVersion",key.get("ruleVersion").longValue())
          .put("reason",str(key,"reason")).put("ordinal",spec.at("/binding/spec/components/0/ordinal").intValue())
          .put("rows",occurrences.size()).put("complete",complete);
      result.set("original",key.get("originalTuple"));
      var options=result.putArray("candidates");
      for(var c:candidates){
        if(options.size()==25)break;
        options.addObject().put("optionId",UUID.randomUUID().toString()).put("label",c.id().toString()).putNull("detail");
      }
      return result;
    }
    End target(JsonNode command,JsonNode item){
      if(!command.hasNonNull("optionId"))return new End(null,null);
      need(complete && item.path("complete").asBoolean(),422,"CHOICE_INVALID");
      int i=0;
      for(var option:item.get("candidates")){
        if(option.get("optionId").equals(command.get("optionId"))){
          var chosen=candidates.get(i);
          return new End(chosen.list(),chosen.id());
        }
        i++;
      }
      throw new ReferenceWire.Error(422,"CHOICE_INVALID");
    }
  }

  private ResourceContext resource(String source,String rule){
    return new ResourceContext("source",source,tenant(),null,Map.of("module","UDP","sourceRef",source,"ruleId",rule));
  }

  // Visibility, including each end of the edge, is checked by the existing graph reader.
  // Never page a raw diagnostic result, nor use an installed plan as proof of visibility.
  Map<String,Group> current(){
    var plans=activePlans();
    ServingSnapshot.check(()->need(activePlans().equals(plans),409,"GROUP_CHANGED"));
    return collect(plans);
  }

  private List<String> activePlans(){
    return db.sql("""
        select i.active::text from ouf_udp.lot_reference_install i
        where i.tenant_id=:t and i.active->'binding' is not null and i.active#>>'{rule,attiva}'='true'
        order by i.rule_id
        """).param("t",tenant()).query(String.class).list();
  }

  Map<String,Group> beforeDecisions(UUID list){
    return collect(activePlans(),list);
  }

  private Map<String,Group> collect(List<String> plans){
    return collect(plans,null);
  }

  private Map<String,Group> collect(List<String> plans,UUID beforeList){
    var groups=new TreeMap<String,Group>();
    var seen=new HashSet<String>();
    for(String plan:plans){
      var spec=read(plan);
      String source=spec.at("/binding/sourceId").asText(),rule=str(spec,"id");
      if(!viewer.permits(READ,resource(source,rule)))continue;
      var index=LotReferenceIndex.parse(spec);
      UUID after=null;
      while(true){
        var ids=db.sql("""
            select distinct l.origin from ouf_udp.lot_reference_posting l
            join ouf_udp.lot_current g on g.visible_hash=l.visible_hash
            where g.tenant_id=:t and g.partition_id=:p and l.plan=:plan and not l.offered
              and (cast(:last as uuid) is null or l.origin>:last) and not ouf_udp.hidden(l.visible_hash,l.origin)
            order by l.origin limit 256
            """).param("t",tenant()).param("p",index.plan().rule().from()).param("plan",index.id())
            .param("last",after,java.sql.Types.OTHER).query(UUID.class).list();
        if(ids.isEmpty())break;
        var rows=lots.linkRows(" and source_id=:s and urban_object_id=any(:ids)",viewer,
            q->q.param("s",source).param("ids",ids.toArray(UUID[]::new)));
        for(var row:rows){
          if(!seen.add(row.get("visible_hash")+"/"+row.get("urban_object_id")) || !lots.readableAnchor(row,viewer))continue;
          var reader=new LotReferenceReader(lots,viewer,"urban.relationship.read");
          for(var doubt:reader.doubts(row,beforeList)){
            var g=new Group(doubt);
            if(!viewer.permits(READ,resource(g.source(),g.rule())))continue;
            groups.computeIfAbsent(hash(g.key),ignored->g).add(doubt);
          }
        }
        if(ids.size()<256)break;
        after=ids.getLast();
      }
    }
    var result=new TreeMap<String,Group>();
    for(var g:groups.values()){
      if(g.item().toString().getBytes(StandardCharsets.UTF_8).length+1>=MIB-512){
        db.sql("""
            insert into ouf_udp.reference_correction(tenant_id,rule_id,version,group_hash,code)
            values(:t,:r,:v,:h,'REFERENCE_COMPONENT_INVALID') on conflict do nothing
            """).param("t",tenant()).param("r",g.rule()).param("v",g.key.get("ruleVersion").longValue())
            .param("h",g.digest()).update();
        continue;
      }
      result.put(g.digest(),g);
    }
    if(!result.isEmpty())db.sql("""
        select group_hash from ouf_udp.reference_command where tenant_id=:t and receipt->>'state'='NEEDS_REVIEW'
          and group_hash=any(:hashes)
        """).param("t",tenant()).param("hashes",result.keySet().toArray(String[]::new))
        .query(String.class).list().forEach(result::remove);
    return result;
  }

  private void freeze(UUID list,Map<String,Group> groups){
    db.sql("""
        insert into ouf_udp.reference_list(list_id,tenant_id,actor,expires_at,groups_count)
        values(:l,:t,:a,clock_timestamp()+interval '15 minutes',:n)
        """).param("l",list).param("t",tenant()).param("a",viewer.subject()).param("n",groups.size()).update();
    int page=1,position=0,bytes=0;
    for(var g:groups.values()){
      var item=g.item();
      int size=item.toString().getBytes(StandardCharsets.UTF_8).length+1;
      // Size was checked before counting the groups.
      if(position==25 || bytes+size>MIB-512){page++;position=bytes=0;}
      var privatePart=JSON.createObjectNode().put("sourceId",g.source()).put("identity",hash(g.key));
      privatePart.set("occurrences",JSON.valueToTree(g.occurrences));
      privatePart.set("candidates",JSON.valueToTree(g.candidates));
      db.sql("""
          insert into ouf_udp.reference_group(group_id,list_id,page,position,group_hash,snapshot,item)
          values(:g,:l,:p,:n,:h,cast(:s as jsonb),cast(:i as jsonb))
          """).param("g",UUID.fromString(str(item,"groupId"))).param("l",list).param("p",page)
          .param("n",++position).param("h",str(item,"groupHash")).param("s",privatePart.toString())
          .param("i",item.toString()).update();
      bytes+=size;
    }
  }

  private Instant expires(UUID list){
    var expiry=db.sql("""
        select expires_at from ouf_udp.reference_list where list_id=:l and tenant_id=:t and actor=:a
        """).param("l",list).param("t",tenant()).param("a",viewer.subject()).query(OffsetDateTime.class).optional()
        .orElseThrow(()->new ReferenceWire.Error(404,"GROUP_NOT_FOUND")).toInstant();
    need(Instant.now().isBefore(expiry),410,"LIST_EXPIRED");
    return expiry;
  }

  // A SELECT can turn MULTIPLE into CONTRADICTED. A receipt alone does not
  // prove that every occurrence has actually left the doubt list.
  private record Occurrence(String rule,String origin,String object,JsonNode tuple){}
  private static java.util.stream.Stream<Occurrence> occurrences(Group group){
    return group.occurrences.keySet().stream().map(id->new Occurrence(group.rule(),group.origin(),id,
        group.key.get("originalTuple")));
  }

  ObjectNode readPage(JsonNode q){
    UUID list=q.has("listId")?UUID.fromString(str(q,"listId")):UUID.randomUUID();
    int page=q.path("page").asInt(1);
    if(q.has("listId"))expires(list);
    var groups=current();
    if(!q.has("listId"))freeze(list,groups);
    var expiry=expires(list);
    var result=JSON.createObjectNode().put("contract","ReferenceDoubtsV1").put("listId",list.toString())
        .put("page",page).put("expiresAt",expiry.toString()).putNull("nextPage");
    var items=result.putArray("items");
    var frozen=db.sql("""
        select g.group_hash,g.page,case when g.page=:p then g.item::text end as item,
               (g.item->>'complete')::boolean as complete,c.command_key is not null as resolved
        from ouf_udp.reference_group g left join ouf_udp.reference_command c
          on c.tenant_id=:t and c.actor=:a and c.group_hash=g.group_hash
          and c.command->>'listId'=g.list_id::text and c.command->>'groupId'=g.group_id::text
          and c.receipt->>'state'='DECIDED'
        where g.list_id=:l order by g.page,g.position
        """).param("l",list).param("p",page).param("t",tenant()).param("a",viewer.subject()).query().listOfRows();
    Map<String,Group> before=null;
    var outstanding=new HashSet<Occurrence>();
    int remaining=0;
    boolean exists=page==1;
    for(var row:frozen){
      int position=(int)row.get("page");
      exists|=position==page;
      if(position>page)result.put("nextPage",page+1);
      String key=(String)row.get("group_hash");
      var group=groups.get(key);
      if(group==null){
        need(Boolean.TRUE.equals(row.get("resolved")),409,"GROUP_CHANGED");
        if(before==null){
          before=beforeDecisions(list);
          groups.values().forEach(g->occurrences(g).forEach(outstanding::add));
        }
        group=before.get(key);
        need(group!=null && occurrences(group).noneMatch(outstanding::contains),409,"GROUP_CHANGED");
      }else{
        remaining++;
        if(row.get("item")!=null)items.add(read((String)row.get("item")));
      }
      need(group!=null && Boolean.valueOf(group.complete).equals(row.get("complete")),409,"GROUP_CHANGED");
    }
    need(exists,404,"GROUP_NOT_FOUND");
    result.put("groups",frozen.size()).put("arrivedLater",groups.size()-remaining);
    need(result.toString().getBytes(StandardCharsets.UTF_8).length<=MIB,503,"INSTALL_WAIT");
    expires(list);
    return viewer.release(result);
  }

  private String require(String capability,ResourceContext scope){
    var decision=viewer.decide(capability,scope);
    need(decision.allowed(),403,AUTH);
    viewer.granted(Set.of(capability),scope,null);
    return decision.decisionRef();
  }

  private record Approval(String decision,String configuration){}

  private Approval authorize(String source,String rule,ResourceContext withdrawal){
    need("HUMAN".equals(viewer.principalType()),403,AUTH);
    var scope=resource(source,rule);
    viewer.requireRead(READ,scope);
    String decision=require(DECIDE,scope);
    String config=withdrawal==null?null:require(ReferenceRules.CONFIG,withdrawal);
    // Revalidate all recorded grants against the active bundle, including the graph reads.
    viewer.fresh();
    return new Approval(decision,config);
  }

  ObjectNode decide(JsonNode q){
    UUID command=UUID.fromString(str(q,"commandKey")),list=UUID.fromString(str(q,"listId"));
    boolean review="REVIEW_RULE".equals(str(q,"choice"));
    ReferenceRules.lock(db,tenant());
    var old=db.sql("""
        select c.actor,c.tenant_id,c.source_id,c.rule_id,c.body_hash,c.receipt::text,
               (e.payload->'binding')::text as binding,a.audit_id
        from ouf_udp.reference_command c
        left join ouf_udp.governance_audit a on a.audit_id=c.decision_ref and a.action='LOT_REFERENCE_REVIEW_RULE'
        left join ouf_udp.reference_event e on e.event_id=a.correlation_id::uuid and e.tenant_id=c.tenant_id
          and e.source_id=c.source_id and e.rule_id=c.rule_id
        where c.command_key=:k
        """).param("k",command).query().listOfRows().stream().findFirst();
    if(old.isPresent()){
      var row=old.get();
      need(viewer.subject().equals(row.get("actor")) && tenant().equals(row.get("tenant_id")),403,AUTH);
      need(hash(q).equals(row.get("body_hash")),409,"EVENT_CONFLICT");
      String source=(String)row.get("source_id"),rule=(String)row.get("rule_id");
      // Older reviews predate the separate configuration audit. Use their immutable source and rule.
      ResourceContext withdrawal=null;
      if(review){
        need(row.get("audit_id")==null || row.get("binding")!=null,409,"GROUP_CHANGED");
        withdrawal=row.get("binding")==null?resource(source,rule):ReferenceRules.resource(read((String)row.get("binding")));
      }
      authorize(source,rule,withdrawal);
      return (ObjectNode)read((String)row.get("receipt"));
    }
    expires(list);
    var frozen=db.sql("""
        select item::text,snapshot->>'sourceId' as source_id from ouf_udp.reference_group
          where list_id=:l and page=:p and group_id=:g for update
        """).param("l",list).param("p",q.get("page").intValue()).param("g",UUID.fromString(str(q,"groupId")))
        .query().listOfRows().stream().findFirst().orElseThrow(()->new ReferenceWire.Error(404,"GROUP_NOT_FOUND"));
    var item=read((String)frozen.get("item"));
    need(q.get("expectedVersion").equals(item.get("version")) && q.get("groupHash").equals(item.get("groupHash")),409,"GROUP_CHANGED");
    var group=collect(activePlans()).get(str(q,"groupHash"));
    need(group!=null && group.source().equals(frozen.get("source_id")) && group.rule().equals(str(item,"ruleId"))
        && item.path("complete").asBoolean()==group.complete,409,"GROUP_CHANGED");
    var withdrawal=review?ReferenceRules.resource(group.spec.get("binding")):null;
    var approval=authorize(group.source(),group.rule(),withdrawal);
    var target=group.target(q,item);
    var ref=UUID.randomUUID();
    var receipt=JSON.createObjectNode().put("commandKey",command.toString()).put("groupId",str(q,"groupId"))
        .put("version",q.get("expectedVersion").longValue()+1).put("decisionRef",ref.toString())
        .put("state",review?"NEEDS_REVIEW":"DECIDED").put("affected",group.occurrences.size());
    need(db.sql("""
        insert into ouf_udp.reference_command(command_key,tenant_id,actor,source_id,rule_id,group_hash,body_hash,
            command,decision_ref,receipt,authorization_decision_ref)
        values(:k,:t,:a,:s,:r,:g,:h,cast(:q as jsonb),:ref,cast(:receipt as jsonb),:policy)
        on conflict do nothing
        """).param("k",command).param("t",tenant()).param("a",viewer.subject()).param("s",group.source())
        .param("r",group.rule()).param("g",group.digest()).param("h",hash(q)).param("q",q.toString())
        .param("ref",ref).param("receipt",receipt.toString()).param("policy",approval.decision()).update()==1,409,"GROUP_CHANGED");
    if(review){
      var event=db.sql("""
          update ouf_udp.reference_plan p set status='NEEDS_REVIEW',automatic=false,spec=null from ouf_udp.reference_head h
          where h.event_id=p.event_id and h.tenant_id=:t and h.source_id=:s and h.rule_id=:r and h.version=:v
            and h.payload->'binding'=cast(:binding as jsonb) returning p.event_id
          """).param("t",tenant()).param("s",group.source()).param("r",group.rule()).param("v",group.key.get("ruleVersion").longValue())
          .param("binding",group.spec.get("binding").toString()).query(UUID.class).optional()
          .orElseThrow(()->new ReferenceWire.Error(409,"GROUP_CHANGED"));
      ReferenceRules.audit(db,ref,viewer,"LOT_REFERENCE_REVIEW_RULE",ReferenceRules.CONFIG,approval.configuration(),
          str(q,"reason"),event.toString(),hash(List.of(group.spec.get("binding"),q)));
      need(db.sql("""
          update ouf_udp.lot_reference_install set active=null,pending=null,fence=fence+1
          where tenant_id=:t and rule_id=:r and (active->>'version')::bigint=:v
          """).param("t",tenant()).param("r",group.rule()).param("v",group.key.get("ruleVersion").longValue())
          .update()==1,409,"GROUP_CHANGED");
    }else apply(group,q,ref,approval.decision(),target);
    var expectedPlans=activePlans();
    ServingSnapshot.check(()->need(activePlans().equals(expectedPlans),409,"GROUP_CHANGED"));
    RuntimeIntakeAuthorization.beforeCommit(()->{expires(list);authorize(group.source(),group.rule(),withdrawal);});
    return receipt;
  }

  void apply(Group group,JsonNode q,UUID ref,String policy,End target){
    var tuple=group.key.get("originalTuple");
    need(target.id()==null || feed.stable(tenant(),target),422,"UNSTABLE_IDENTITY");
    for(var occurrence:group.occurrences.entrySet()){
      var origin=new End(group.origin(),UUID.fromString(occurrence.getKey()));
      need(feed.stable(tenant(),origin),422,"UNSTABLE_IDENTITY");
      long number=occurrence.getValue()+1;
      UUID audit=UUID.randomUUID();
      ReferenceRules.audit(db,audit,viewer,FAMILY,DECIDE,policy,str(q,"reason"),str(q,"commandKey"),
          LotReferenceFeed.evidence(tenant(),group.rule(),origin,tuple,number,target));
      db.sql("insert into ouf_udp.reference_evidence(decision_ref,audit_id) values(:ref,:audit)")
          .param("ref",ref).param("audit",audit).update();
      feed.approve(tenant(),group.rule(),origin,tuple,number,target,viewer.subject(),audit.toString(),
          ReferenceRules.decisionCompatibility(group.spec));
    }
  }
}
