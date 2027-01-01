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
  @org.springframework.beans.factory.annotation.Autowired(required=false) CsvComparison versions;
  @org.springframework.beans.factory.annotation.Autowired CsvRunAuthority runs;
  @org.springframework.beans.factory.annotation.Autowired(required=false) CodelistPendingRepository pending;
  @org.springframework.beans.factory.annotation.Autowired(required=false) LotClosure closure;
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.visibility.enabled:false}") boolean visibility;
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final LotContract contract;
  private final PublishedRuntimeConfiguration publications;
  private final HandoffIntakeService intake;
  private final CanonicalMaterializer types;
  /** Parts of a grouped lot written together. Each one holds a connection while it writes. */
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.lot-bulk.publish-workers:4}") int workers=4;
  /** Elements of a part, about. The smaller they are, the more of them fit together in the memory of the process. */
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.lot-bulk.publish-part-elements:1000}") int partSize=1_000;
  private static final long RENEWAL=java.util.concurrent.TimeUnit.MINUTES.toNanos(1);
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

  record Claim(Scope scope,long fence,int attempt,JsonNode bundle,JsonNode event,boolean owner,boolean bulk){}
  record Prepared(JsonNode document,List<LotGraph.Contribution> items,String documentHash,CsvOwnerClient.Proof proof,
                  LotRecheck renewal,LotBuild.Built built,LotLifecycle lifecycle,CsvApplication version,String referenceInputs){
    Prepared(JsonNode document,List<LotGraph.Contribution> items,String documentHash,CsvOwnerClient.Proof proof,
             LotRecheck renewal,LotBuild.Built built,LotLifecycle lifecycle,CsvApplication version){
      this(document,items,documentHash,proof,renewal,built,lifecycle,version,
          built==null?LotReferencePreparation.inputs(document):built.inputs());
    }
  }

  // Not the thread of the scheduler: a large lot lasts minutes, and the other periodic work must go on.
  private final java.util.concurrent.ExecutorService thread=java.util.concurrent.Executors.newSingleThreadExecutor(
      Thread.ofPlatform().name("lot-promotion").daemon().factory());
  private final java.util.concurrent.atomic.AtomicBoolean busy=new java.util.concurrent.atomic.AtomicBoolean();
  private volatile boolean stopping;

  @Scheduled(fixedDelayString="${ouf.udp.execution.poll-delay-ms:1000}",
             initialDelayString="${ouf.udp.execution.initial-delay-ms:1000}")
  void schedule(){
    if(stopping || !busy.compareAndSet(false,true))return;
    thread.execute(()->{
      try{tick();}
      finally{busy.set(false);}
    });
  }

  @jakarta.annotation.PreDestroy void close() throws InterruptedException {
    stopping=true;
    thread.shutdown();
    thread.awaitTermination(10,java.util.concurrent.TimeUnit.SECONDS);
  }

  /** One lot at a time in each process. */
  void tick(){
    worker.run(this::promoteNext);
  }

  private void promoteNext(){
    if(closure!=null)closure.run();
    questions();
    var claim=claim();
    if(claim==null)return;
    try{
      var prepared=prepare(claim);
      long start=System.nanoTime();
      try{tx.executeWithoutResult(status->publish(claim,prepared));}
      finally{if(claim.bulk())published(claim,(System.nanoTime()-start)/1_000_000);}
      if(claim.bulk())questions();
    }catch(LotBuild.Lost another){
      // The lot is no longer of this attempt: who took it has already written why.
      return;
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

  /** Completes the questions of the lots already published. One that fails is taken up again and holds only its partition. */
  void questions(){
    if(pending==null)return;
    for(String visible:pending.unfinished()){
      long start=System.nanoTime();
      try{
        int batches=0;
        do batches++;while(Boolean.TRUE.equals(tx.execute(status->pending.step(visible))));
        LOG.info("UDP_LOT_QUESTIONS_COMPLETE generation={} batches={} ms={}",visible,batches,(System.nanoTime()-start)/1_000_000);
      }catch(RuntimeException failure){
        LOG.warn("UDP_LOT_QUESTIONS_RETRY generation={} ms={} reason={}",visible,(System.nanoTime()-start)/1_000_000,LotRetry.of(failure).reason());
      }
    }
  }

  /** What a grouped lot has become, also when nothing was published. Never a value of the source. */
  private void published(Claim claim,long ms){
    try{
      var now=db.sql("select state,reason from ouf_udp.lot_candidate where id=:id").param("id",claim.scope().id()).query().singleRow();
      LOG.info("UDP_LOT_BUILD_PUBLICATION lot={} attempt={} ms={} state={} reason={}",claim.scope().id(),claim.fence(),ms,
          now.get("state"),now.get("reason"));
    }catch(RuntimeException unavailable){
      LOG.info("UDP_LOT_BUILD_PUBLICATION lot={} attempt={} ms={} state=UNKNOWN",claim.scope().id(),claim.fence(),ms);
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
        union all
        select id,reason from ouf_udp.lot_candidate c
        where state='READY' and retry_since is not null and reason<>'VERIFYING' and deadline<=clock_timestamp()
          and not exists(select from ouf_udp.lot_issue i where i.candidate_id=c.id and i.resolved_at is null)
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
            and not exists(select from ouf_udp.lot_ahead a where a.candidate_id=c.id and a.lease>clock_timestamp())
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
          returning c.fence,c.attempts,work.bundle::text,c.outcome::text,work.owner_bound,c.transport='BULK'
        """).param("periodic",head!=null && head.enabled()).query((rs,i)->{
          var event=read(rs.getString(4));
          return new Claim(Scope.of(event.get("lot")),rs.getLong(1),rs.getInt(2),read(rs.getString(3)),event,rs.getBoolean(5),rs.getBoolean(6));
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
              state=case when r.accepted+r.rejected=(r.outcome->>'handoffCount')::bigint then 'READY' else 'WAITING' end,
              due=greatest(clock_timestamp(),r.retry_after),
              retry_since=coalesce(r.retry_since,(select opened_at from ouf_udp.lot_issue where candidate_id=r.id),clock_timestamp())
            where r.id=:id and r.state='HELD' and exists(select"""+HELD+" and c.id=r.id)")
            .param("id",id).param("reasons",LotRetry.RESUMABLE).update();
      }catch(RuntimeException failure){
        // Another lot has just taken its place: the next cycle does not look at this one any more.
        if(failure instanceof org.springframework.dao.DuplicateKeyException)continue;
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
      (exists(select from ouf_udp.lot_human_approval u join ouf_udp.governance_audit a on a.audit_id=u.decision_ref
        join ouf_udp.lot_delivery x on x.candidate_id=%s and x.handoff_id=u.handoff_id
        where a.action='TERMINAL_DISCARD' and a.outcome='APPROVED'))
      """;

  // From the decisions of the persons, few, to the elements of the lot: offset 0 keeps this direction.
  private static final String DISCARDED_GROUPED="""
      exists(select from ouf_udp.lot_human_approval u join ouf_udp.governance_audit a on a.audit_id=u.decision_ref
        where a.action='TERMINAL_DISCARD' and a.outcome='APPROVED'
          and exists(select from ouf_udp.lot_delivery x where x.candidate_id=:id and x.handoff_id=u.handoff_id offset 0))
      """;

  private static final String HELD=" "+"""
      from ouf_udp.lot_candidate c join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref and p.enabled and not p.revoked
      where c.state='HELD' and c.reason in (:reasons) and c.refused_hash is null
        and not exists(select from ouf_udp.lot_conflict f where f.candidate_id=c.id)
        and not (%s or %s) and not %s
        and not\s""".formatted(LotRetry.REVOKED.formatted("p"),LotRetry.CONFLICT.formatted("p"),LotPlace.TAKEN)+DISCARDED.formatted("c.id");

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
    outcome(claim);
    var permission=claim.owner()?runs.promotion(event.get("lot"),null):null;
    var basis=basis(claim);
    var profiles=basis.profiles();
    var elements=elements(claim,basis);
    if(claim.bulk()){
      var granted=permission;
      // Nothing written here is visible, so it needs no permission: only a denial already known stops it.
      var built=build(claim,basis,elements,()->{
        keep(claim);
        if(granted!=null && runs.client.state(granted)==CsvOwnerClient.State.DENIED)throw LotHead.denied();
      },null).run();
      return prepared(claim,profiles,permission,null,null,built,built.lifecycle(),basis.version());
    }
    var columns=basis.columns();
    var items=new ArrayList<LotGraph.Contribution>();
    var manifest=new ArrayList<JsonNode>();
    var rows=db.sql("""
        select d.item::text,d.payload::text,d.urban_id,d.raw_id,d.row_ref,d.occurrence_key,d.root_id,d.source_clock
        from ouf_udp.lot_delivery d where d.candidate_id=:id
        """).param("id",claim.scope().id()).query().listOfRows();
    if(basis.version()!=null && CsvLocalKey.present(b))LotOccurrence.rowPin(b,db.sql("""
        select not exists(select from ouf_udp.lot_delivery d where d.candidate_id=:id
          and not exists(select from ouf_udp.lot_owner_raw r
            where r.tenant_id=:tenant and r.run_id=(d.payload->>'ingestionRunId')::uuid
              and r.idempotency_key='raw:'||substring(d.item->>'sourceObjectId' from 8) and r.lake_object_id=d.raw_id))
        """).param("id",claim.scope().id()).param("tenant",claim.scope().tenant()).query(Boolean.class).single());
    var segments=new HashMap<UUID,LakeCatalogRepository.Segment>();
    var originals=basis.version()==null?null:intake.originals(rows.stream()
        .map(row->(UUID)row.get("raw_id")).distinct().toArray(UUID[]::new),segments);
    String approved=basis.fileHash();
    long rawBytes=0,kept=worker.nanos.getAsLong();
    for(var row:rows){
      // Each original is read from the storage: together they can take longer than one reservation.
      if(worker.nanos.getAsLong()-kept>=RENEWAL){
        keep(claim);
        kept=worker.nanos.getAsLong();
      }
      var item=read((String)row.get("item"));
      var p=read((String)row.get("payload"));
      manifest.add(item);
      var payload=map(p);
      elements.delivery(item,p,payload);
      var identity=map(p.get("sourceIdentity"));
      var raw=originals==null?intake.sourceRaw(payload,identity):intake.sourceRaw(payload,identity,false,originals::get);
      check(raw.id().equals(row.get("raw_id")) && CsvColumnAccess.rawAllowed(b,raw.accessLabel()));
      rawBytes=Math.addExact(rawBytes,raw.size());
      check(rawBytes<=67108864L);
      if(permission!=null)permission=current(event,permission);
      var record=S3LakeObjectStorageAdapter.ownerStorage(()->originals==null?
          intake.lotRaw(raw):intake.lotRaw(raw,segments.get(raw.id())));
      items.add(elements.contribution(row,p,record,raw,()->{
        if(basis.version()==null)LotOccurrence.verifyRow(db,b,p,record,approved);
        else LotOccurrence.verifyRow(b,p,record,basis.attested());
      }));
    }
    manifest.sort(Comparator.comparing(i->str(i,"handoffId")));
    check(hash(manifest).equals(str(event,"handoffsHash")));
    items.sort(Comparator.comparing(LotGraph.Contribution::handoff));
    var lifecycle=tx.execute(status->LotLifecycle.plan(db,claim.scope(),event,elements.csv));
    items.replaceAll(lifecycle::apply);
    var external=new ArrayList<Map.Entry<String,LotGraph.External>>();
    boolean grouped=grouped(claim.scope());
    var base=basis.version()!=null?JSON.createObjectNode():grouped?known(claim,items,columns,external):db.sql("""
        select jsonb_build_object('stableKeys',coalesce((
          select jsonb_object_agg(k.key_digest,jsonb_build_object('urban',k.urban_object_id)) from ouf_udp.lot_known_key k
          where k.visible_hash=g.visible_hash),'{}'))::text from ouf_udp.lot_current g join ouf_udp.lot_candidate c on c.id=g.candidate_id
        where g.partition_id=:p and g.visible_hash=:h and c.bundle_ref=:ref
        """).param("p",claim.scope().partition()).param("h",event.at("/lot/baseVisibleHash").textValue(),java.sql.Types.VARCHAR)
        .param("ref",claim.scope().ref()).query(String.class).optional().map(LotContract::read).orElseGet(JSON::createObjectNode);
    var graph=new LotGraph(b,event,base,columns,null,lifecycle.missing());
    if(basis.version()!=null)graph.versioned=true;
    else if(grouped)external.forEach(x->graph.available(x.getKey(),x.getValue().urban(),x.getValue().visible()));
    else{
      var others=db.sql("""
          select k.key_digest as key,k.urban_object_id::text as urban,g.visible_hash from ouf_udp.lot_current g
            join ouf_udp.lot_candidate c on c.id=g.candidate_id
            cross join lateral (select * from ouf_udp.lot_known_key x where x.visible_hash=g.visible_hash offset 0) k
          where c.bundle_ref=:r and g.partition_id<>:p limit 10001
          """).param("r",claim.scope().ref()).param("p",claim.scope().partition()).query().listOfRows();
      check(others.size()<=10000);
      for(var row:others)graph.available((String)row.get("key"),UUID.fromString((String)row.get("urban")),(String)row.get("visible_hash"));
    }
    graph.prepareIdentities(items);
    var document=graph.build(items,elements.readers);
    document.setAll(elements.shared());
    document.get("objects").forEach(elements::properties);
    return prepared(claim,profiles,permission,document,items,null,lifecycle,basis.version());
  }

  private void outcome(Claim claim){
    contract.binding(claim.bundle(),claim.event().get("lot"));
    check(!CsvColumnAccess.enabled(claim.bundle()) || claim.owner());
    contract.envelope(claim.event(),false);
    report(claim.bundle(),claim.event());
    check("COMPLETE".equals(str(claim.event(),"status")) && claim.event().path("blocks").isEmpty());
  }

  /** What the elements are compared with. @param attested the ordered hashes of a grouped or versioned file */
  private record Basis(PublishedRuntimeConfiguration.Profiles profiles,JsonNode columns,JsonNode groups,RowHashes attested,String fileHash,CsvApplication version){}
  private Basis basis(Claim claim){
    var b=claim.bundle();
    var event=claim.event();
    String fileHash=null;
    CsvApplication version=null;
    JsonNode groups=null,columns=JSON.createObjectNode();
    RowHashes attested=null;
    if("CSV".equals(b.at("/source/mode").asText())){
      var pins=db.sql("""
          select ((a.capabilities-'rowGroups')||jsonb_build_object('candidateHash',a.candidate_hash))::text from ouf_udp.lot_asset x join ouf_udp.lot_installation i using(attestation_ref)
          join ouf_udp.lot_attestation a using(attestation_ref)
          where i.bundle_ref=:r and jsonb_array_length(x.row_hashes)=:n and x.file_hash=a.capabilities->>'fileHash'
            and (not jsonb_exists(a.capabilities,'csvAsset') or x.unit_hash=:unit)
          """).param("unit",hash(b.at("/source/unitProfileRef"))).param("r",claim.scope().ref()).param("n",event.get("rows").asLong()).query(String.class).single();
      var caps=read(pins);
      fileHash=str(caps,"fileHash");
      groups=groups(claim.scope().ref());
      columns=caps.path("csvColumns");
      if(caps.has("csvAsset"))
        version=new CsvApplication(versions,db,caps.get("csvAsset"),str(caps,"candidateHash"),b,event);
      if(claim.bulk() || version!=null)attested=attested(claim.scope().ref(),event.get("rows").intValue());
      check(columns.isObject() && columns.size()==b.path("include").size());
      LotOccurrence.verifyOutcome(b,groups,event);
    }
    var profiles=claim.owner()?publications.csvPublication(b):publications.lotPublication(b);
    LotCompatibility.nativePins(b,profiles);
    return new Basis(profiles,columns,groups,attested,fileHash,version);
  }
  private LotElements elements(Claim claim,Basis basis){
    var elements=new LotElements(claim.bundle(),claim.event(),basis.profiles(),basis.columns(),basis.groups(),contract,types);
    elements.version=basis.version();
    return elements;
  }
  private LotBuild build(Claim claim,Basis basis,LotElements elements,Runnable alive,LotBuild.Arrivals arrivals){
    var originals=new java.util.concurrent.ConcurrentHashMap<String,LakeCatalogRepository.LakeObject>();
    return new LotBuild(db,tx,pending,elements,claim.scope(),claim.fence(),workers,partSize,
        // A whole acquisition is always RESTRICTED and says nothing about the label of a single value.
        p->originals.computeIfAbsent(str(p,"rawObjectRef"),ref->intake.sourceRaw(map(p),map(p.get("sourceIdentity")),true)),
        basis.attested(),alive,arrivals);
  }

  /**
   * The rows of a lot whose groups are still arriving. It decides nothing about the lot: prepare() makes every check again
   * when the lot is closed, and uses these rows only if they come from the same inputs.
   */
  void ahead(Claim claim,LotBuild.Arrivals arrivals,Runnable alive){
    outcome(claim);
    var basis=basis(claim);
    build(claim,basis,elements(claim,basis),alive,arrivals).run();
  }

  private Prepared prepared(Claim claim,PublishedRuntimeConfiguration.Profiles profiles,CsvOwnerClient.Proof permission,
                            JsonNode document,List<LotGraph.Contribution> items,LotBuild.Built built,LotLifecycle lifecycle,CsvApplication version){
    var b=claim.bundle();
    keep(claim);
    var digest=document==null?null:HistoricalContractCatalog.hash(document.toString());
    var inputs=new Prepared(document,items,digest,null,null,built,lifecycle,version);
    new LotReferencePreparation(db,tx).prepare(claim,inputs,()->keep(claim));
    // Refresh activation after slow reads. All remote I/O is outside the publication transaction.
    var refreshed=claim.owner()?publications.csvPublication(b):publications.lotPublication(b);
    if(CsvColumnAccess.enabled(b))LotCompatibility.nativePins(b,refreshed);
    check(refreshed.bundle().equals(profiles.bundle()));
    // Both proofs last seconds, whatever the preparation took: ask for them last, never one from the cache.
    var renewal=requiresRecheck(claim.scope().id())
        ?LotRecheck.resolve(db,publications,b,"PROMOTE:"+str(claim.event(),"outcomeHash"),hash(refreshed.bundle())):null;
    if(claim.bulk() && permission!=null)runs.client.forget(permission);
    var proof=claim.owner()?runs.promotion(claim.event().get("lot"),permission):null;
    keep(claim);
    return new Prepared(document,items,digest,proof,renewal,built,lifecycle,version,inputs.referenceInputs());
  }

  private CsvOwnerClient.Proof current(JsonNode event,CsvOwnerClient.Proof permission){
    if(runs.client.state(permission)!=CsvOwnerClient.State.CURRENT)permission=runs.promotion(event.get("lot"),permission);
    runs.client.checkCurrent(permission);
    return permission;
  }

  /** The reservation of a long preparation. It ends by itself five minutes after the process that wrote it. */
  private void keep(Claim claim){
    if(stopping)throw new LotBuild.Lost();
    if(db.sql("""
        update ouf_udp.lot_candidate c set due=clock_timestamp()+interval '5 minutes'
        where id=:id and state='READY' and fence=:f and due>clock_timestamp()
          and exists(select from ouf_udp.lot_profile p where p.bundle_ref=c.bundle_ref and p.enabled and not p.revoked)
        """).param("id",claim.scope().id()).param("f",claim.fence()).update()!=1)throw new LotBuild.Lost();
  }

  // The identities of a grouped lot are rows, and may be more than a single lot could load: look up only the keys used.
  private boolean grouped(Scope key){
    return db.sql("""
        select exists(select from ouf_udp.lot_build b join ouf_udp.lot_partition s on s.visible_hash=b.visible_hash
          join ouf_udp.lot_candidate c on c.id=b.candidate_id where c.bundle_ref=:r)
        """).param("r",key.ref()).query(Boolean.class).single();
  }
  private JsonNode known(Claim claim,List<LotGraph.Contribution> items,JsonNode columns,
                         List<Map.Entry<String,LotGraph.External>> external){
    var index=new LotIndex(id->id);
    var graph=new LotGraph(claim.bundle(),claim.event(),JSON.createObjectNode(),columns,index);
    items.forEach(graph::identify);
    var base=JSON.createObjectNode();
    var keys=base.putObject("stableKeys");
    LotBuild.known(db,claim.scope(),claim.event().at("/lot/baseVisibleHash").textValue(),index,
        (digest,urban)->keys.putObject(digest).put("urban",urban.toString()),(digest,found)->external.add(Map.entry(digest,found)));
    return base;
  }

  private RowHashes attested(String ref,int rows){
    var hashes=new RowHashes(rows);
    LotBuild.stream(db,tx,"""
        select h.value from ouf_udp.lot_asset x join ouf_udp.lot_installation i using(attestation_ref)
        cross join lateral jsonb_array_elements_text(x.row_hashes) with ordinality h(value,n) where i.bundle_ref=:r order by h.n
        """,Map.of("r",ref),rs->hashes.add(rs.getString(1)));
    return hashes.complete();
  }
  // The group of each row. The names are few: each one is kept once.
  private JsonNode groups(String ref){
    var names=new HashMap<String,JsonNode>();
    var groups=JSON.createArrayNode();
    LotBuild.stream(db,tx,"""
        select h.value from ouf_udp.lot_installation i join ouf_udp.lot_attestation a using(attestation_ref)
        cross join lateral jsonb_array_elements(a.capabilities->'rowGroups') with ordinality h(value,n) where i.bundle_ref=:r order by h.n
        """,Map.of("r",ref),rs->groups.add(names.computeIfAbsent(rs.getString(1),LotContract::read)));
    return groups;
  }

  void validateProperty(boolean csv,UdpPorts.PropertyRule rule,JsonNode value){LotElements.property(types,csv,rule,value);}

  void publish(Claim claim,Prepared prepared){
    var key=claim.scope();
    var event=claim.event();
    if(prepared.version()!=null)versions.fence(prepared.version().asset);
    ApiQuarantineService.lockSource(db,key.tenant(),key.source());
    var locked=db.sql("""
        select s.seq,s.visible_hash,c.accepted+c.rejected as accounted,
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
    // For ever, whatever the order in which the versions of a source are withdrawn: the row of the data set is locked.
    if(new Visibility(db).withdrawn(key.partition())){
      hold(db,key.id(),"RETIRED_OR_REVOKED");
      return;
    }
    if(claim.owner())runs.client.protectCommit(prepared.proof(),()->{});
    var state=locked.getFirst();
    boolean periodic=LotHead.isPeriodic(db,key.tenant(),key.source(),key.ref());
    boolean csv="CSV".equals(claim.bundle().at("/source/mode").asText());
    // INSTALL and publication serialize on the source. Never publish a build prepared before its model was superseded.
    if(periodic && db.sql("select exists(select from ouf_udp.lot_model where bundle_ref=:r and successor is not null)")
        .param("r",key.ref()).query(Boolean.class).single()){
      hold(db,key.id(),"STALE_BASE");
      return;
    }
    if(periodic || csv){
      if(head==null || !Boolean.TRUE.equals(state.get("complete_receipt")))return;
      if(csv)head.csvInstalled(key.tenant(),key.source(),key.ref(),null,null);
      else{
        if(!head.enabled())return;
        if(!head.partitionKey.equals(str(event.get("lot"),"partitionKey")))throw LotHead.denied();
        head.installed(key.tenant(),key.source(),key.ref(),null,null);
      }
      check("COMPLETE".equals(str(event,"status")) && event.path("blocks").isEmpty()
          && event.get("handoffCount").longValue()==(Integer)state.get("accounted"));
    }
    // The build has counted the elements of its lot, and nothing is added after the closure.
    check(claim.bulk() || prepared.items().size()==event.get("handoffCount").longValue());
    if(claim.bulk())check(originalsReadable(key,CsvColumnAccess.enabled(claim.bundle())));
    else check(db.sql("""
        select l.lake_object_id from ouf_udp.lake_object l
        join ouf_udp.lot_delivery d on d.raw_id=l.lake_object_id
        where d.candidate_id=:id and l.state in ('VERIFIED','COMPACTED')
          and l.tenant_id=:tenant and l.source_id=:source and l.tier='RAW'
          and (not :classified or l.access_label='RESTRICTED')
          and l.type_code=d.item->>'typeCode'
        order by l.lake_object_id for share of l
        """).param("id",key.id()).param("tenant",key.tenant()).param("source",key.source())
        .param("classified",CsvColumnAccess.enabled(claim.bundle())).query(UUID.class).list().size()==prepared.items().size());
    // The questions of this lot follow those of the previous one, also when a person has already answered.
    if(CodelistPendingRepository.asking(db,key.partition()))
      throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_QUESTIONS_UNFINISHED");
    long seq=event.at("/lot/sequenceNo").longValue();
    if(seq!=(Long)state.get("seq")+1 || !Objects.equals(state.get("visible_hash"),event.at("/lot/baseVisibleHash").textValue())){
      hold(db,key.id(),prepared.version()==null?"STALE_BASE":"CSV_BASE_CHANGED");
      return;
    }
    if("CSV".equals(claim.bundle().at("/source/mode").asText()) && CsvRowNumber.again(db,key)){
      hold(db,key.id(),CsvRowNumber.REPLACEMENT);
      return;
    }
    boolean forbidden=(claim.bulk()?prepared.built().retired():csv && LotLifecycle.forbidden(db,key))
        || db.sql("select exists(select from ouf_udp.lot_tombstone where partition_id=:p and seq>:seq) or "
            +(claim.bulk()?DISCARDED_GROUPED:DISCARDED.formatted(":id"))).param("p",key.partition()).param("seq",seq)
            .param("id",key.id()).query(Boolean.class).single();
    if(forbidden){hold(db,key.id(),"RETIRED_OR_REVOKED");return;}
    // Recheck the decisions after taking the source lock, also when reusing an already complete build.
    if(!prepared.lifecycle().fence.equals(LotLifecycle.fence(db,key)))
      throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_WITHDRAWALS_CHANGED");
    check(!db.sql("select exists(select from ouf_udp.api_source_block where tenant_id=:t and source_id=:s)")
        .param("t",key.tenant()).param("s",key.source()).query(Boolean.class).single());
    if(state.get("visible_hash")!=null && !db.sql("""
        select exists(select from ouf_udp.lot_current where partition_id=:p and visible_hash=:h)
        """).param("p",key.partition()).param("h",state.get("visible_hash")).query(Boolean.class).single())
      // The base is not readable now, for example while its authority is being renewed.
      throw LotHead.denied();
    String baseRef=null;
    if((periodic || csv) && state.get("visible_hash")!=null){
      baseRef=db.sql("""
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
    if(claim.bulk()){
      if(db.sql("""
          select exists(select from (select distinct dependency_hash from ouf_udp.lot_dependency where visible_hash=:h) d
            where not exists(select from ouf_udp.lot_current c
              where c.visible_hash=d.dependency_hash and c.tenant_id=:t and c.source_id=:s offset 0))
          """).param("h",prepared.built().visible()).param("t",key.tenant()).param("s",key.source()).query(Boolean.class).single())
        throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_DEPENDENCY_CHANGED");
    }else if(periodic || csv){
      var document=prepared.document();
      for(String field:List.of("objects","bindings","typeIndex","geometries","aggregates","proofs",
          "nativeLists","stableKeys","dependencies","datatypes"))
        check(document.path(field).isObject());
      check(document.path("edges").isArray() && document.path("inverse").isArray()
          && document.get("edges").size()==document.get("inverse").size());
      if(!document.get("dependencies").isEmpty() && !db.sql("""
          select not exists(select from jsonb_each_text(cast(:dependencies as jsonb)) d
            where not exists(select from ouf_udp.lot_current c join ouf_udp.lot_object o using(visible_hash)
              where c.visible_hash=d.value and c.tenant_id=:t and c.source_id=:s and o.urban_object_id=d.key::uuid offset 0))
          """).param("dependencies",document.get("dependencies").toString())
          .param("t",key.tenant()).param("s",key.source()).query(Boolean.class).single())
        throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_DEPENDENCY_CHANGED");
    }
    // Verify the exact serialization passed to PostgreSQL, including native decimal values.
    String serialized=claim.bulk()?null:prepared.document().toString();
    if(!claim.bulk())check(prepared.documentHash().equals(HistoricalContractCatalog.hash(serialized)));
    if(csv && CsvRunAuthority.ownerProfile(db,key.tenant(),key.source(),key.ref())!=claim.owner())throw LotHead.denied();
    if(claim.owner())runs.verify(prepared.proof(),event.get("lot"),CsvOwnerClient.Operation.PROMOTE);
    if(prepared.renewal()!=null)prepared.renewal().recordEffect(db);
    else RuntimeIntakeAuthorization.beforeCommit(()->{
      if(requiresRecheck(key.id()))throw PublicationAccessFailure.network();
    });
    if(CodelistValueVerifier.present(claim.bundle()))check(pending!=null);
    var version=prepared.version();
    String previous=baseRef;
    if(version==null){
      if(csv && versions!=null)CsvComparison.require(!db.sql("""
          select exists(select from ouf_udp.csv_source where tenant=:tenant and source_id=:source and head is not null)
          """).param("tenant",key.tenant()).param("source",key.source()).query(Boolean.class).single(),"CSV_BASE_CHANGED");
      commit(claim,prepared,previous,null,periodic,serialized);
      return;
    }
    CsvComparison.require(Objects.equals(previous,version.version.path("basePublicationRef").textValue()),"CSV_BASE_CHANGED");
    var pub=new CsvComparison.Publication(UUID.randomUUID(),UUID.fromString(str(event.get("lot"),"lotId")),str(event,"outcomeHash"));
    var result=versions.promote(version.ref,version.candidate,pub,CsvApplication.access(db,claim.bundle(),event),
        ()->commit(claim,prepared,previous,pub,periodic,serialized));
    if(result.has("code"))hold(db,key.id(),str(result,"code"));
  }

  private void commit(Claim claim,Prepared prepared,String baseRef,CsvComparison.Publication pub,boolean periodic,String serialized){
    var key=claim.scope();
    var event=claim.event();
    boolean csv="CSV".equals(claim.bundle().at("/source/mode").asText());
    long seq=event.at("/lot/sequenceNo").longValue();
    String visible=LotBuild.visible(event);
    // Pin rules and predecessor projections before composing their successor.
    var references=new LotReferencePreparation(db,tx);
    var batch=references.fence(claim,prepared);
    if(claim.bulk())publishBuild(claim,prepared.built());
    else write(claim,prepared,visible,serialized);
    if(pub!=null)prepared.version().compose(db,visible,event.at("/lot/baseVisibleHash").textValue(),pub);
    else if(csv)CsvRowNumber.assign(db,key,event);
    prepared.lifecycle().publish(db,key,visible);
    // Retained objects are present only after composition and lifecycle publication.
    if(pending!=null){
      if(claim.bulk())pending.publish(claim.bundle(),key.partition(),visible);
      else pending.promote(claim.bundle(),key.partition(),visible,
          prepared.items().stream().filter(c->!c.excluded()).toList());
    }
    references.publish(claim,batch,visible);
    if(periodic)head.installed(key.tenant(),key.source(),key.ref(),null,null);
    if(csv)head.csvInstalled(key.tenant(),key.source(),key.ref(),null,null);
    if(claim.owner())runs.verify(prepared.proof(),event.get("lot"),CsvOwnerClient.Operation.PROMOTE);
    db.sql("update ouf_udp.lot_partition set seq=:n,visible_hash=:h,read_number=read_number+1 where id=:p")
        .param("n",seq).param("h",visible).param("p",key.partition()).update();
    if(csv && baseRef!=null)new Visibility(db).follow(key.partition(),baseRef,key.ref(),claim.bundle(),
        pub==null?null:prepared.version().base(),visibility);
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

  /** The rows are already there. What depends on the other lots of the source is decided now, under its lock. */
  private void publishBuild(Claim claim,LotBuild.Built built){
    var key=claim.scope();
    LotResults.settle(db,key,built.visible(),built.lifecycle());
    // Before the questions: the values of this lot count from here. The results take their positions together: all above
    // those already given to this source, whose lock is held. Another source may use a number in between, and no reader
    // compares the positions of two sources.
    if(db.sql("""
        update ouf_udp.lot_build set state='PUBLISHED',published_at=transaction_timestamp(),position=nextval('ouf_udp.codelist_position'),
          results_from=(select min(nextval(feed.sequence)) from
            (select pg_get_serial_sequence('ouf_udp.api_handoff_outcome','position')::regclass sequence offset 0) feed
            cross join generate_series(1,results))
        where visible_hash=:h and state='COMPLETE' and fence=:f and inputs=:inputs
        """).param("h",built.visible()).param("f",built.fence()).param("inputs",built.inputs()).update()!=1)throw new LotBuild.Lost();
  }

  private void write(Claim claim,Prepared prepared,String visible,String serialized){
    var key=claim.scope();
    db.sql("""
        insert into ouf_udp.lot_generation(visible_hash,candidate_id,partition_id,seq,document,held_rows)
        values(:h,:id,:p,:seq,cast(:doc as jsonb),:held)
        """).param("h",visible).param("id",key.id()).param("p",key.partition())
        .param("held",LotOccurrence.heldRows(claim.event()))
        .param("seq",claim.event().at("/lot/sequenceNo").longValue()).param("doc",serialized).update();
    var objects=new HashMap<String,JsonNode>();
    prepared.document().get("objects").properties().forEach(e->objects.put(e.getKey(),e.getValue()));
    var ids=objects.keySet().toArray(String[]::new);
    // Only the table of a file is read as a whole.
    var classes="CSV".equals(claim.bundle().at("/source/mode").asText())?new LotClasses(claim.bundle().get("include"),objects):null;
    // Materialized: read from the table, each part would open the whole document again for every object and edge.
    int objectCount=db.sql("""
        with g as materialized (
          select visible_hash,document->'objects' as objects,jsonb_build_object('datatypes',document->'datatypes')||
            case when jsonb_exists(document,'columnAccess')
              then jsonb_build_object('columnAccess',document->'columnAccess') else '{}'::jsonb end as shared
          from ouf_udp.lot_generation where visible_hash=:h)
        insert into ouf_udp.lot_object(visible_hash,urban_object_id,revision_id,canonical_type,body,class)
        select g.visible_hash,o.key::uuid,coalesce((o.value->>'revisionId')::uuid,gen_random_uuid()),o.value->>'classIri',
          o.value||g.shared,x.class::uuid
        from g cross join lateral jsonb_each(g.objects) o
        left join unnest(cast(:id as text[]),cast(:class as text[])) as x(id,class) on x.id=o.key
        """).param("h",visible).param("id",ids)
        .param("class",Arrays.stream(ids).map(id->classes==null?null:classes.of(id)).toArray(String[]::new)).update();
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
          select visible_hash from ouf_udp.lot_current
          where tenant_id=:t and source_id=:s and visible_hash in (select dependency from anchored))
        insert into ouf_udp.lot_reference(visible_hash,dependency_hash,source_object_id,relation_iri,target_object_id)
        select a.visible_hash,d.visible_hash,a.source::uuid,a.relation,a.target::uuid
        from anchored a join d on d.visible_hash=a.dependency
        where exists(select from ouf_udp.lot_object o where o.visible_hash=d.visible_hash
          and o.urban_object_id in (a.source::uuid,a.target::uuid))
        """).param("h",visible).param("t",key.tenant()).param("s",key.source()).update();
    check(objectCount==prepared.document().get("objects").size() && edgeCount==prepared.document().get("edges").size());
    if(prepared.document().has("openLinks")){
      LotBuild.openLinks(db,visible,prepared.document().get("openLinks"));
      LotBuild.finishOpenLinks(db,visible);
    }
    if(classes!=null){
      objects.keySet().forEach(classes::add);
      for(var edge:prepared.document().get("edges"))
        if(objects.containsKey(edge.get(0).asText()) && objects.containsKey(edge.get(2).asText()))
          classes.link(edge.get(0).asText(),edge.get(1).asText(),edge.get(2).asText());
      classes.write(db,visible,LotClasses.ANY);
    }
    LotClasses.waiting(db,visible);
    LotResults.finish(db,key,prepared.items().stream().filter(c->c.payload().has("apiObservation")).toList());
  }

  // Every part of the acquisition, held until the commit. The foreign key of a row names its part.
  private boolean originalsReadable(Scope key,boolean classified){
    var readable=db.sql("""
        select l.lake_object_id from ouf_udp.lake_object l
        where l.lake_object_id in (select lake_object_id from ouf_udp.lot_original where candidate_id=:id)
          and l.state in ('VERIFIED','COMPACTED') and l.tenant_id=:tenant and l.source_id=:source and l.tier='RAW'
          and (not :classified or l.access_label='RESTRICTED') and l.type_code=:type
        order by l.lake_object_id for share of l
        """).param("id",key.id()).param("tenant",key.tenant()).param("source",key.source()).param("classified",classified)
        .param("type",LakeOriginals.TYPE).query(UUID.class).list();
    return !readable.isEmpty() && db.sql("select count(distinct lake_object_id) from ouf_udp.lot_original where candidate_id=:id")
        .param("id",key.id()).query(Integer.class).single()==readable.size();
  }

  // Past 24 hours or the old attempt limit the lot keeps retrying, with a durable open issue.
  private void pause(Claim claim,RuntimeException failure,String reason){
    int overdue=db.sql("""
        with paused as (
          update ouf_udp.lot_candidate set
            due=case when deadline<=now() then greatest(:due,now()+interval '15 minutes') else :due end,
            retry_after=case when deadline<=now() then greatest(:due,now()+interval '15 minutes') else :due end,
            reason=:reason,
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
