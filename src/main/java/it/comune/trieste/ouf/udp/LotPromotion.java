package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotIntake.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.*;
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotPromotion {
  private static final Logger LOG=LoggerFactory.getLogger(LotPromotion.class);
  @org.springframework.beans.factory.annotation.Autowired LotHead head;
  @org.springframework.beans.factory.annotation.Autowired CsvRunAuthority runs;
  @org.springframework.beans.factory.annotation.Autowired(required=false) CodelistPendingRepository pending;
  @org.springframework.beans.factory.annotation.Autowired(required=false) LotClosure closure;
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final LotContract contract;
  private final PublishedRuntimeConfiguration publications;
  private final HandoffIntakeService intake;
  private final CanonicalMaterializer types;
  private static final long RESUME_PAUSE=java.util.concurrent.TimeUnit.MINUTES.toNanos(1);
  final LotWorkerCycle worker=new LotWorkerCycle(LotPromotion.class);
  private volatile Long resumeFailedAt;

  LotPromotion(JdbcClient db,TransactionTemplate tx,LotContract contract,PublishedRuntimeConfiguration publications,
               HandoffIntakeService intake,CanonicalMaterializer types){
    this.db=db;
    this.tx=tx;
    this.contract=contract;
    this.publications=publications;
    this.intake=intake;
    this.types=types;
  }

  record Claim(Scope scope,long fence,int attempt,JsonNode bundle,JsonNode event,boolean owner){}
  record Prepared(JsonNode document,List<LotGraph.Contribution> items,String documentHash,CsvOwnerClient.Proof proof,LotRecheck renewal){}

  @Scheduled(fixedDelayString="${ouf.udp.execution.poll-delay-ms:1000}",
             initialDelayString="${ouf.udp.execution.initial-delay-ms:1000}")
  public void tick(){
    worker.run(this::promoteNext);
  }

  private void promoteNext(){
    if(closure!=null)closure.run();
    var claim=claim();
    if(claim==null)return;
    try{
      var prepared=prepare(claim);
      tx.executeWithoutResult(status->publish(claim,prepared));
    }catch(LotGraph.Unresolved relation){
      if("NO_MATCH".equals(relation.getMessage())){
        db.sql("""
            update ouf_udp.lot_candidate set state='WAITING',reason='NO_MATCH',due=clock_timestamp(),retry_since=null
            where id=:id and state='READY' and fence=:f and due>clock_timestamp()
            """).param("id",claim.scope().id()).param("f",claim.fence()).update();
      }else stop(claim,relation.getMessage());
    }catch(RuntimeException failure){
      var verdict=LotRetry.of(failure);
      if(verdict.temporary())pause(claim,failure,verdict.reason());
      else stop(claim,verdict.reason());
    }
  }

  Claim claim(){
    db.sql("""
        update ouf_udp.lot_candidate c set state='HELD',fence=fence+1,reason='REVOKED'
        from ouf_udp.lot_profile p where p.bundle_ref=c.bundle_ref and c.state in ('WAITING','READY')
          and (not p.enabled or p.revoked) returning c.reason
        """).query(String.class).list().forEach(LotRetry::warn);
    db.sql("""
        update ouf_udp.lot_candidate c set state='HELD',fence=fence+1,reason='CONFLICT'
        from ouf_udp.lot_profile p where p.bundle_ref=c.bundle_ref
          and (c.state in ('WAITING','READY') or (c.state='HELD' and c.reason='EXHAUSTED'))
          and %s returning c.reason
        """.formatted(LotRetry.CONFLICT.formatted("p"))).query(String.class).list().forEach(LotRetry::warn);
    resume();
    // Deliveries may still arrive after 24 hours. Report the wait once and keep the lot open.
    db.sql("""
        with late as (
          update ouf_udp.lot_candidate set reason='DELIVERIES_OVERDUE',retry_since=coalesce(retry_since,deadline)
          where state='WAITING' and reason is null and deadline<=clock_timestamp() returning id,reason
        )
        insert into ouf_udp.lot_issue(candidate_id,reason) select id,reason from late
        on conflict(candidate_id) do update set reason=excluded.reason,resolved_at=null
        """).update();
    return db.sql("""
        with work as (
          select c.id,p.bundle,coalesce(v.generation,0) as observed,
            exists(select from ouf_udp.lot_attestation a where a.bundle_ref=c.bundle_ref
              and a.tenant_id=p.tenant_id and a.source_id=p.source_id and a.capabilities->>'sourceBinding'='OWNER') as owner_bound from ouf_udp.lot_candidate c
          join ouf_udp.lot_authorized p using(bundle_ref)
          left join ouf_udp.lot_availability v using(bundle_ref)
          join ouf_udp.lot_partition s on s.id=c.partition_id
          where (c.state='READY' or (c.state='WAITING' and c.reason='NO_MATCH' and v.generation>c.observed_generation))
            and c.due<=clock_timestamp() and p.enabled and not p.revoked
            -- prepare() still expects one RAW copy for each element: a bulk lot stays READY until it can read lot_row.
            and c.transport='SINGLE'
            and (c.lot->>'sequenceNo')::bigint<=s.seq+1
            and (:periodic or not exists(select from ouf_udp.lot_installation i
                join ouf_udp.lot_attestation a using(attestation_ref)
                where i.bundle_ref=c.bundle_ref and a.capabilities->'periodicApi'='true'::jsonb))
          order by c.due,c.id limit 1 for update of c skip locked
        )
        update ouf_udp.lot_candidate c set fence=fence+1,attempts=attempts+1,
            observed_generation=work.observed,total_attempts=total_attempts+1,state='READY',
            due=clock_timestamp()+interval '5 minutes',reason='VERIFYING'
          from work where c.id=work.id
          returning c.fence,c.attempts,work.bundle::text,c.outcome::text,work.owner_bound
        """).param("periodic",head!=null && head.enabled()).query((rs,i)->{
          var event=read(rs.getString(4));
          return new Claim(Scope.of(event.get("lot")),rs.getLong(1),rs.getInt(2),read(rs.getString(3)),event,rs.getBoolean(5));
        }).optional().orElse(null);
  }

  // The new fence excludes a late worker of the previous session. Every check runs again from the
  // start. A discard by a person, a conflict or a refused outcome stays closed.
  // Each row has its own statement: one that cannot resume never stops the others or the cycle.
  private void resume(){
    if(resumeFailedAt!=null && worker.nanos.getAsLong()-resumeFailedAt<RESUME_PAUSE)return;
    resumeFailedAt=null;
    List<String> held;
    try{
      held=db.sql("select c.id"+HELD).param("reasons",LotRetry.RESUMABLE).query(String.class).list();
    }catch(RuntimeException failure){
      postponeResume(failure);
      return;
    }
    for(String id:held){
      try{
        db.sql("""
            update ouf_udp.lot_candidate r set fence=r.fence+1,attempts=0,reason=null,
              state=case when r.accepted=(r.outcome->>'handoffCount')::bigint then 'READY' else 'WAITING' end,
              due=greatest(clock_timestamp(),r.retry_after),
              retry_since=coalesce(r.retry_since,(select opened_at from ouf_udp.lot_issue where candidate_id=r.id),clock_timestamp())
            where r.id=:id and r.state='HELD' and exists(select"""+HELD+" and c.id=r.id)")
            .param("id",id).param("reasons",LotRetry.RESUMABLE).update();
      }catch(RuntimeException failure){
        if(!LotDatabaseFailure.rejectedData(failure)){
          postponeResume(failure);
          continue;
        }
        try{
          db.sql("update ouf_udp.lot_candidate set reason='UDP_LOT_DATA_REJECTED' where id=:id and state='HELD'")
              .param("id",id).update();
        }catch(RuntimeException later){postponeResume(later);}
      }
    }
  }

  private void postponeResume(RuntimeException failure){
    if(resumeFailedAt==null)LOG.warn("UDP_LOT_RESUME_RETRY failure={}",failure.getClass().getSimpleName());
    resumeFailedAt=worker.nanos.getAsLong();
  }

  // A HUMAN approval counts even before its delivery as a conclusion.
  private static final String DISCARDED="""
      (exists(select from ouf_udp.lot_delivery x join ouf_udp.lot_human_approval u using(handoff_id)
        join ouf_udp.governance_audit a on a.audit_id=u.decision_ref
        where x.candidate_id=%s and a.action='TERMINAL_DISCARD' and a.outcome='APPROVED'))
      """;

  private static final String HELD=" "+"""
      from ouf_udp.lot_candidate c join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref and p.enabled and not p.revoked
      where c.state='HELD' and c.reason in (:reasons) and c.refused_hash is null
        and not exists(select from ouf_udp.lot_conflict f where f.candidate_id=c.id)
        and not (%s or %s)
        and not\s""".formatted(LotRetry.REVOKED.formatted("p"),LotRetry.CONFLICT.formatted("p"))+DISCARDED.formatted("c.id");

  private boolean requiresRecheck(String id){
    return db.sql("""
        select exists(select from ouf_udp.lot_candidate c
          join ouf_udp.lot_installation i using(bundle_ref)
          join ouf_udp.lot_attestation a on a.attestation_ref=i.attestation_ref
          where c.id=:id and (c.retry_since<=clock_timestamp()-interval '24 hours'
            or a.expires_at<=clock_timestamp()
            or exists(select from ouf_udp.lot_consent_limit l where l.attestation_ref=i.attestation_ref)))
        """).param("id",id).query(Boolean.class).single();
  }

  Prepared prepare(Claim claim){
    var b=claim.bundle();
    var event=claim.event();
    contract.binding(b,event.get("lot"));
    boolean classified=CsvColumnAccess.enabled(b);
    check(!classified || claim.owner());
    contract.envelope(event,false);
    report(b,event);
    check("COMPLETE".equals(str(event,"status")) && event.path("blocks").isEmpty());
    var permission=claim.owner()?runs.promotion(event.get("lot"),null):null;
    String fileHash=null;
    JsonNode groups=null,columns=JSON.createObjectNode();
    boolean csv="CSV".equals(b.at("/source/mode").asText());
    if(csv){
      var pins=db.sql("""
          select a.capabilities::text from ouf_udp.lot_asset x join ouf_udp.lot_installation i using(attestation_ref)
          join ouf_udp.lot_attestation a using(attestation_ref)
          where i.bundle_ref=:r and jsonb_array_length(x.row_hashes)=:n and x.file_hash=a.capabilities->>'fileHash'
          """).param("r",claim.scope().ref()).param("n",event.get("rows").asLong()).query(String.class).single();
      var caps=read(pins);
      fileHash=str(caps,"fileHash");
      groups=caps.path("rowGroups");
      columns=caps.path("csvColumns");
      check(columns.isObject() && columns.size()==b.path("include").size());
      LotOccurrence.verifyOutcome(b,groups,event);
    }
    var profiles=claim.owner()?publications.csvPublication(b):publications.lotPublication(b);
    LotCompatibility.nativePins(b,profiles);
    var renewal=requiresRecheck(claim.scope().id())
        ?LotRecheck.resolve(db,publications,b,"PROMOTE:"+str(event,"outcomeHash"),hash(profiles.bundle())):null;
    var rules=new HashMap<String,UdpPorts.PropertyRule>();
    for(var rule:profiles.materialization().properties())check(rules.put(rule.propertyIri(),rule)==null);
    JsonNode policies=JSON.valueToTree(profiles.bundle().get("dataAccessPolicies"));
    // Freeze the exact classification checked for every delivery into the promoted generation.
    var columnAccess=classified?CsvColumnAccess.classification(b):null;
    var expectedLabels=LotContract.expectedLabels(b,columnAccess);
    var handoffLabels=classified?CsvColumnAccess.handoffLabels(policies,b):null;
    var edgeLabels=new HashSet<String>();
    if(!classified)for(var node:b.get("nodes"))for(var hop:node.get("path")){
      String label=null;
      for(var policy:policies){
        if(!"RELATIONSHIP".equals(policy.path("scope").asText())
            || !hop.get("propertyIri").equals(policy.get("target")))continue;
        check(label==null);
        label=str(policy,"label");
      }
      check(label!=null && Set.of("OPEN","ANONYMOUS").contains(label));
      edgeLabels.add(label);
    }
    var readers=contract.readers(b);
    var items=new ArrayList<LotGraph.Contribution>();
    var manifest=new ArrayList<JsonNode>();
    var rows=db.sql("""
        select item::text,payload::text,urban_id,raw_id,row_ref,occurrence_key,root_id from ouf_udp.lot_delivery where candidate_id=:id
        """).param("id",claim.scope().id()).query().listOfRows();
    long rawBytes=0;
    for(var row:rows){
      var item=read((String)row.get("item"));
      var p=read((String)row.get("payload"));
      if(CsvLocalKey.present(b))contract.storedItem(item);
      check(hash(p).equals(str(item,"payloadHash")));
      manifest.add(item);
      LotContract.payload(b,p,expectedLabels);
      if(classified)check(handoffLabels.equals(p.get("dataAccessLabels")));
      else check(index(p.get("dataAccessLabels"),"labelId").keySet().containsAll(edgeLabels));
      PublishedRuntimeConfiguration.verifyExecutionRefs(profiles.bundle(),map(p.get("contractRefs")));
      var payload=map(p);
      RowPropertyProvenance.verify(payload,profiles.bundle());
      var source=map(p.get("sourceIdentity"));
      var raw=intake.sourceRaw(payload,source);
      check(raw.id().equals(row.get("raw_id")) && CsvColumnAccess.rawAllowed(b,raw.accessLabel()));
      rawBytes=Math.addExact(rawBytes,raw.size());
      check(rawBytes<=67108864L);
      if(permission!=null){
        if(runs.client.state(permission)!=CsvOwnerClient.State.CURRENT)permission=runs.promotion(event.get("lot"),permission);
        runs.client.checkCurrent(permission);
      }
      var record=S3LakeObjectStorageAdapter.ownerStorage(()->intake.lotRaw(raw));
      var proof=LotOccurrence.verify(b,event.get("lot"),p,record,raw);
      if(!readers.isEmpty()){
        LotContract.validatePayload(new FrozenContractValidator(JSON),p);
        CodelistPendingService.verify(b,p,proof.properties(),readers);
      }
      if(fileHash!=null){
        LotOccurrence.verifyRow(db,b,p,record,fileHash);
        var at=LotOccurrence.parse(p);
        LotOccurrence.rowPin(b,at.group().equals(groups.path((int)at.ordinal()).textValue()));
      }
      LotOccurrence.rowPin(b,proof.row().equals(row.get("row_ref")) && proof.key().equals(row.get("occurrence_key"))
          && proof.root().equals(row.get("root_id")));
      items.add(new LotGraph.Contribution((UUID)row.get("urban_id"),p,proof.properties()));
    }
    manifest.sort(Comparator.comparing(i->str(i,"handoffId")));
    check(hash(manifest).equals(str(event,"handoffsHash")));
    items.sort(Comparator.comparing(LotGraph.Contribution::handoff));
    var base=db.sql("""
        select jsonb_build_object('stableKeys',g.document->'stableKeys')::text from ouf_udp.lot_current g join ouf_udp.lot_candidate c on c.id=g.candidate_id
        where g.partition_id=:p and g.visible_hash=:h and c.bundle_ref=:ref
        """).param("p",claim.scope().partition()).param("h",event.at("/lot/baseVisibleHash").textValue(),java.sql.Types.VARCHAR)
        .param("ref",claim.scope().ref()).query(String.class).optional().map(LotContract::read).orElseGet(JSON::createObjectNode);
    var graph=new LotGraph(b,event,base,columns);
    var external=db.sql("""
        select k.key,k.value->>'urban' as urban,g.visible_hash from ouf_udp.lot_current g
          join ouf_udp.lot_candidate c on c.id=g.candidate_id
          cross join lateral jsonb_each(g.document->'stableKeys') k
        where c.bundle_ref=:r and g.partition_id<>:p limit 10001
        """).param("r",claim.scope().ref()).param("p",claim.scope().partition()).query().listOfRows();
    check(external.size()<=10000);
    for(var row:external)graph.available((String)row.get("key"),UUID.fromString((String)row.get("urban")),(String)row.get("visible_hash"));
    graph.prepareIdentities(items);
    var document=graph.build(items,readers);
    if(classified)document.set("columnAccess",columnAccess);
    for(var object:document.get("objects")){
      var entries=object.get("properties").fields();
      while(entries.hasNext()){
        var e=entries.next();
        var rule=rules.get(e.getKey());
        check(rule!=null);
        // Local SKOS is proved by the LIST/CONCEPT pair. Exact Points have already
        // passed the geographic range and CRS proof. The v1 converter uses binary64.
        if(!e.getValue().has("localConcept") && !e.getValue().has("geoJson"))
          validateProperty(csv,rule,e.getValue());
      }
    }
    var datatypes=document.putObject("datatypes");
    rules.forEach((iri,rule)->datatypes.put(iri,rule.datatype()));
    // Refresh activation after slow reads. All remote I/O is outside the publication transaction.
    var refreshed=claim.owner()?publications.csvPublication(b):publications.lotPublication(b);
    if(classified)LotCompatibility.nativePins(b,refreshed);
    check(refreshed.bundle().equals(profiles.bundle()));
    var proof=claim.owner()?runs.promotion(event.get("lot"),permission):null;
    return new Prepared(document,items,HistoricalContractCatalog.hash(document.toString()),proof,renewal);
  }

  void validateProperty(boolean csv,UdpPorts.PropertyRule rule,JsonNode value){
    // LotGraph already matched the cell against its pinned reader. A four-digit local
    // year can cross either calendar boundary by at most one day in UTC.
    String text=value.textValue();
    if(csv && text!=null && (text.startsWith("-0001-12-31T") || text.startsWith("+10000-01-01T"))
        && "datetime".equals(rule.canonicalType().type())){
      try{
        if(!Instant.parse(text).toString().equals(text))throw CanonicalValueType.dataError();
        return;
      }catch(DateTimeException invalid){throw CanonicalValueType.dataError();}
    }
    types.validate(rule,JSON.convertValue(value,Object.class));
  }

  void publish(Claim claim,Prepared prepared){
    var key=claim.scope();
    var event=claim.event();
    ApiQuarantineService.lockSource(db,key.tenant(),key.source());
    var locked=db.sql("""
        select s.seq,s.visible_hash,c.accepted,
          (c.receipt is not null and c.refused_hash is null and c.lot=c.outcome->'lot') as complete_receipt
          from ouf_udp.lot_candidate c
          join ouf_udp.lot_partition s on s.id=c.partition_id join ouf_udp.lot_profile p using(bundle_ref)
        where c.id=:id and c.state='READY' and c.fence=:f and c.due>clock_timestamp()
          and p.enabled and not p.revoked
          and exists(select from ouf_udp.lot_authorized a where a.bundle_ref=c.bundle_ref)
          and p.bundle=cast(:b as jsonb) and c.outcome=cast(:e as jsonb)
        for update of c,s,p
        """).param("id",key.id()).param("f",claim.fence()).param("b",claim.bundle().toString())
        .param("e",event.toString()).query().listOfRows();
    if(locked.isEmpty())return;
    // resume() may have waited for this row and decided on an older snapshot. Every denial is read
    // again here, after the source lock held by all those who write one, hence on committed data.
    if(db.sql("""
        select exists(select from ouf_udp.lot_conflict where candidate_id=:id)
          or exists(select from ouf_udp.lot_candidate where id=:id and refused_hash is not null)
        """).param("id",key.id()).query(Boolean.class).single()){
      hold(db,key.id(),"CONFLICT");
      return;
    }
    if(claim.owner())runs.client.protectCommit(prepared.proof(),()->{});
    var state=locked.getFirst();
    boolean periodic=LotHead.isPeriodic(db,key.tenant(),key.source(),key.ref());
    boolean csv="CSV".equals(claim.bundle().at("/source/mode").asText());
    if(periodic || csv){
      if(head==null || !Boolean.TRUE.equals(state.get("complete_receipt")))return;
      if(csv)head.csvInstalled(key.tenant(),key.source(),key.ref(),null,null);
      else{
        if(!head.enabled())return;
        if(!head.partitionKey.equals(str(event.get("lot"),"partitionKey")))throw LotHead.denied();
        head.installed(key.tenant(),key.source(),key.ref(),null,null);
      }
      check("COMPLETE".equals(str(event,"status")) && event.path("blocks").isEmpty()
          && prepared.items().size()==(Integer)state.get("accepted"));
    }
    check(prepared.items().size()==event.get("handoffCount").longValue());
    var authorized=db.sql("""
        select l.lake_object_id from ouf_udp.lake_object l
        join ouf_udp.lot_delivery d on d.raw_id=l.lake_object_id
        where d.candidate_id=:id and l.state in ('VERIFIED','COMPACTED')
          and l.tenant_id=:tenant and l.source_id=:source and l.tier='RAW'
          and (not :classified or l.access_label='RESTRICTED')
          and l.type_code=d.item->>'typeCode'
        order by l.lake_object_id for share of l
        """).param("id",key.id()).param("tenant",key.tenant()).param("source",key.source())
        .param("classified",CsvColumnAccess.enabled(claim.bundle())).query(UUID.class).list();
    check(authorized.size()==prepared.items().size());
    long seq=event.at("/lot/sequenceNo").longValue();
    if(seq!=(Long)state.get("seq")+1 || !Objects.equals(state.get("visible_hash"),event.at("/lot/baseVisibleHash").textValue())){
      hold(db,key.id(),"STALE_BASE");
      return;
    }
    boolean forbidden=db.sql("""
        select exists(select from ouf_udp.lot_tombstone t where t.partition_id=:p and
          (t.seq>:seq or exists(select from ouf_udp.lot_delivery d where d.candidate_id=:id
            and d.item->>'typeCode'=t.type_code and d.item->>'sourceObjectId'=t.object_id
            and d.payload->>'operation'='UPSERT')))
        or exists(select from ouf_udp.lot_delivery d join ouf_udp.lake_object l on l.lake_object_id=d.raw_id
            where d.candidate_id=:id and l.state not in ('VERIFIED','COMPACTED'))
        or """+DISCARDED.formatted(":id")).param("p",key.partition()).param("seq",seq).param("id",key.id()).query(Boolean.class).single();
    if(forbidden){hold(db,key.id(),"RETIRED_OR_REVOKED");return;}
    check(!db.sql("select exists(select from ouf_udp.api_source_block where tenant_id=:t and source_id=:s)")
        .param("t",key.tenant()).param("s",key.source()).query(Boolean.class).single());
    if(state.get("visible_hash")!=null && !db.sql("""
        select exists(select from ouf_udp.lot_current where partition_id=:p and visible_hash=:h)
        """).param("p",key.partition()).param("h",state.get("visible_hash")).query(Boolean.class).single()){
      // A deny caused by this very lot may be lifted only after rebuilding without the retired bindings.
      // Otherwise the base is not readable now, for example while its authority is being renewed.
      if(!db.sql("select exists(select from ouf_udp.lot_tombstone where partition_id=:p and seq=:n)")
          .param("p",key.partition()).param("n",seq).query(Boolean.class).single())throw LotHead.denied();
    }
    if((periodic || csv) && state.get("visible_hash")!=null){
      String baseRef=db.sql("""
          select c.bundle_ref from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
          where g.visible_hash=:h and g.partition_id=:p and g.seq=:seq and c.state='PROMOTED'
          """).param("h",state.get("visible_hash")).param("p",key.partition()).param("seq",seq-1)
          .query(String.class).single();
      if(!key.ref().equals(baseRef)){
        if(csv)head.csvPredecessor(key.tenant(),key.source(),baseRef);
        else head.installed(key.tenant(),key.source(),baseRef,null,null);
      }
    }
    if(!db.sql("""
        select exists(select from ouf_udp.lot_candidate c left join ouf_udp.lot_availability v using(bundle_ref)
          where c.id=:id and c.observed_generation=coalesce(v.generation,0))
        """).param("id",key.id()).query(Boolean.class).single()){
      db.sql("update ouf_udp.lot_candidate set reason='NO_MATCH',state='WAITING',due=clock_timestamp() where id=:id")
          .param("id",key.id()).update();
      return;
    }
    if(periodic || csv){
      var document=prepared.document();
      for(String field:List.of("objects","bindings","typeIndex","geometries","aggregates","proofs",
          "nativeLists","stableKeys","dependencies","datatypes"))
        check(document.path(field).isObject());
      check(document.path("edges").isArray() && document.path("inverse").isArray()
          && document.get("edges").size()==document.get("inverse").size());
      if(!document.get("dependencies").isEmpty() && !db.sql("""
          select not exists(select from jsonb_each_text(cast(:dependencies as jsonb)) d
            where not exists(select from ouf_udp.lot_current where visible_hash=d.value
              and tenant_id=:t and source_id=:s and jsonb_exists(document->'objects',d.key)))
          """).param("dependencies",document.get("dependencies").toString())
          .param("t",key.tenant()).param("s",key.source()).query(Boolean.class).single())
        throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_DEPENDENCY_CHANGED");
    }
    // Verify the exact serialization passed to PostgreSQL, including native decimal values.
    String serialized=prepared.document().toString();
    check(prepared.documentHash().equals(HistoricalContractCatalog.hash(serialized)));
    if(csv && CsvRunAuthority.ownerProfile(db,key.tenant(),key.source(),key.ref())!=claim.owner())throw LotHead.denied();
    if(claim.owner())runs.verify(prepared.proof(),event.get("lot"),CsvOwnerClient.Operation.PROMOTE);
    if(prepared.renewal()!=null)prepared.renewal().recordEffect(db);
    else RuntimeIntakeAuthorization.beforeCommit(()->{
      if(requiresRecheck(key.id()))throw PublicationAccessFailure.network();
    });
    String visible=hash(List.of("visible",str(event,"outcomeHash")));
    db.sql("""
        insert into ouf_udp.lot_generation(visible_hash,candidate_id,partition_id,seq,document)
        values(:h,:id,:p,:seq,cast(:doc as jsonb))
        """).param("h",visible).param("id",key.id()).param("p",key.partition()).param("seq",seq)
        .param("doc",serialized).update();
    // Materialized: read from the table, each part would open the whole document again for every object and edge.
    int objectCount=db.sql("""
        with g as materialized (
          select visible_hash,document->'objects' as objects,jsonb_build_object('datatypes',document->'datatypes')||
            case when jsonb_exists(document,'columnAccess')
              then jsonb_build_object('columnAccess',document->'columnAccess') else '{}'::jsonb end as shared
          from ouf_udp.lot_generation where visible_hash=:h)
        insert into ouf_udp.lot_object(visible_hash,urban_object_id,revision_id,canonical_type,body)
        select g.visible_hash,o.key::uuid,coalesce((o.value->>'revisionId')::uuid,gen_random_uuid()),o.value->>'classIri',
          o.value||g.shared
        from g cross join lateral jsonb_each(g.objects) o
        """).param("h",visible).update();
    int edgeCount=db.sql("""
        with g as materialized (
          select visible_hash,document->'edges' as edges,document->'dependencies' as dependencies
          from ouf_udp.lot_generation where visible_hash=:h)
        insert into ouf_udp.lot_edge(visible_hash,source_object_id,relation_iri,target_object_id)
        select g.visible_hash,(e->>0)::uuid,e->>1,(e->>2)::uuid
        from g cross join lateral jsonb_array_elements(g.edges) e
        where not jsonb_exists(g.dependencies,e->>0) and not jsonb_exists(g.dependencies,e->>2)
        """).param("h",visible).update();
    edgeCount+=db.sql("""
        with g as materialized (
          select visible_hash,document->'edges' as edges,document->'dependencies' as dependencies
          from ouf_udp.lot_generation where visible_hash=:h),
        anchored as materialized (
          select g.visible_hash,coalesce(g.dependencies->>(e->>0),g.dependencies->>(e->>2)) as dependency,
            e->>0 as source,e->>1 as relation,e->>2 as target
          from g cross join lateral jsonb_array_elements(g.edges) e),
        d as materialized (
          select visible_hash,document->'objects' as objects from ouf_udp.lot_current
          where tenant_id=:t and source_id=:s and visible_hash in (select dependency from anchored))
        insert into ouf_udp.lot_reference(visible_hash,dependency_hash,source_object_id,relation_iri,target_object_id)
        select a.visible_hash,d.visible_hash,a.source::uuid,a.relation,a.target::uuid
        from anchored a join d on d.visible_hash=a.dependency
        where jsonb_exists(d.objects,a.source) or jsonb_exists(d.objects,a.target)
        """).param("h",visible).param("t",key.tenant()).param("s",key.source()).update();
    check(objectCount==prepared.document().get("objects").size() && edgeCount==prepared.document().get("edges").size());
    if(CodelistValueVerifier.present(claim.bundle()))check(pending!=null);
    if(pending!=null)pending.promote(claim.bundle(),key.partition(),visible,prepared.items());
    for(var item:prepared.items())if(item.payload().has("apiObservation"))finish(key,item);
    if(periodic)head.installed(key.tenant(),key.source(),key.ref(),null,null);
    if(csv)head.csvInstalled(key.tenant(),key.source(),key.ref(),null,null);
    if(claim.owner())runs.verify(prepared.proof(),event.get("lot"),CsvOwnerClient.Operation.PROMOTE);
    db.sql("update ouf_udp.lot_partition set seq=:n,visible_hash=:h,denied=false where id=:p")
        .param("n",seq).param("h",visible).param("p",key.partition()).update();
    // An authority that ends during this transaction rolls it back, without judging the lot.
    if(db.sql("""
        update ouf_udp.lot_candidate c set state='PROMOTED',reason=null,retry_since=null where id=:id and fence=:f
          and exists(select from ouf_udp.lot_authorized a where a.bundle_ref=c.bundle_ref)
          and due>clock_timestamp()
        """).param("id",key.id()).param("f",claim.fence()).update()!=1
        || !db.sql("select exists(select from ouf_udp.lot_current where visible_hash=:h)")
            .param("h",visible).query(Boolean.class).single())throw LotHead.denied();
    db.sql("""
        insert into ouf_udp.lot_availability(bundle_ref,generation) values(:r,1)
        on conflict(bundle_ref) do update set generation=ouf_udp.lot_availability.generation+1
        """).param("r",key.ref()).update();
  }

  private void finish(Scope key,LotGraph.Contribution item){
    var observation=ApiObservation.parse(map(item.payload()));
    String epoch=ApiQuarantineService.currentEpoch(db,key.tenant(),key.source());
    check(epoch==null || epoch.equals(observation.epoch()));
    check(!db.sql("select "+ApiConflictOccurrences.BLOCKED_BY_OCCURRENCE.formatted(":t",":s",":h"))
        .param("t",key.tenant()).param("s",key.source()).param("h",item.handoff()).query(Boolean.class).single());
    var prior=db.sql("""
        select d.payload::text,f.urban_object_id from ouf_udp.lot_final f
          join ouf_udp.lot_delivery d using(handoff_id)
        where f.tenant_id=:t and f.source_id=:s and f.source_object_id=:o and d.item->>'typeCode'=:type
        order by position desc limit 1
        """).param("t",key.tenant()).param("s",key.source()).param("o",item.sourceObject()).param("type",item.type())
        .query().listOfRows();
    ApiObservation.State state=null;
    boolean same=false,republished=false;
    if(!prior.isEmpty()){
      var previous=prior.getFirst();
      var old=ApiObservation.parse(map(read((String)previous.get("payload"))));
      check(Objects.equals(old.epoch(),observation.epoch()) && old.revision()<=observation.revision());
      if(old.revision()==observation.revision()){
        check(old.hash().equals(observation.hash()) && old.operation().equals(observation.operation()));
        republished=!old.rendering().equals(observation.rendering());
        same=!republished && Objects.equals(old.generation(),observation.generation());
      }
      state=new ApiObservation.State(old.revision(),"TOMBSTONE".equals(old.operation())?"EVENT":null,
          old.generation(),null,(UUID)previous.get("urban_object_id"));
    }
    var result=observation.decide(state,same,false,republished);
    check(result!=ApiObservation.Outcome.SUPERSEDED && result!=ApiObservation.Outcome.CONFLICT);
    db.sql("""
        insert into ouf_udp.lot_final(handoff_id,tenant_id,source_id,ingestion_run_id,source_object_id,revision,outcome,urban_object_id)
        values(:h,:t,:s,:run,:o,:r,:outcome,cast(:urban as uuid))
        """).param("h",item.handoff()).param("t",key.tenant()).param("s",key.source())
        .param("run",str(item.payload(),"ingestionRunId")).param("o",item.sourceObject()).param("r",observation.revision())
        .param("outcome",result.name()).param("urban",item.deleted()?null:item.urban().toString(),java.sql.Types.VARCHAR).update();
  }

  // Past 24 hours or the old attempt limit the lot keeps retrying, with a durable open issue.
  private void pause(Claim claim,RuntimeException failure,String reason){
    int overdue=db.sql("""
        with paused as (
          update ouf_udp.lot_candidate set due=:due,retry_after=:due,reason=:reason,
            retry_since=coalesce(retry_since,clock_timestamp())
          where id=:id and state='READY' and fence=:f and due>clock_timestamp()
          returning id,reason,attempts>=attempt_limit or deadline<=clock_timestamp() as overdue
        )
        insert into ouf_udp.lot_issue(candidate_id,reason) select id,reason from paused where overdue
        on conflict(candidate_id) do update set reason=excluded.reason,resolved_at=null
        """).param("due",LotRetry.next(claim.attempt(),failure)).param("reason",reason)
        .param("id",claim.scope().id()).param("f",claim.fence()).update();
    LOG.info("UDP_LOT_RETRY candidate={} reason={} attempt={}",claim.scope().id(),reason,claim.attempt());
    if(overdue==1)LOG.warn("UDP_LOT_RETRY_OVERDUE candidate={} reason={} attempt={}",claim.scope().id(),reason,claim.attempt());
  }
  private void stop(Claim claim,String reason){
    int changed=db.sql("""
        update ouf_udp.lot_candidate set state='HELD',reason=:r,retry_since=null where id=:id and state='READY'
          and fence=:f and due>clock_timestamp()
        """).param("r",reason).param("id",claim.scope().id()).param("f",claim.fence()).update();
    if(changed==1)LotRetry.warn(reason);
  }
}
