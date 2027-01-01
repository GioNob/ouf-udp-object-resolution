package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@Service
public class HandoffIntakeService {
  @Value("${ouf.udp.codelist-v2-enabled:false}") private boolean codelistV2;
  @Value("${ouf.udp.codelist-v3-enabled:false}") private boolean codelistV3;
  @Value("${ouf.udp.execution.enabled:false}") private boolean executionEnabled;
  @Value("${ouf.udp.deferred-visibility.enabled:false}") private boolean deferred;
  @Value("${ouf.udp.property-provenance.enabled:false}") private boolean apiProvenanceEnabled;
  @org.springframework.beans.factory.annotation.Autowired private LakeCatalogRepository lakeCatalog;
  @org.springframework.beans.factory.annotation.Autowired(required=false) private PublishedRuntimeConfiguration publications;
  private final JdbcClient db;private final ObjectMapper json;private final FrozenContractValidator contracts;private final LakeLifecycleService lake;private final TransactionTemplate transactions;private final boolean lakeRequired;private final int rawRetentionDays;private final String rawRetentionClass;private final String rawAccessLabel;private final String tenantId;
  public HandoffIntakeService(JdbcClient db,ObjectMapper json,FrozenContractValidator contracts,LakeLifecycleService lake,TransactionTemplate transactions,@Value("${ouf.udp.lake.required:true}") boolean lakeRequired,@Value("${ouf.udp.lake.raw-retention-days:0}") int rawRetentionDays,@Value("${ouf.udp.lake.raw-retention-class:}") String rawRetentionClass,@Value("${ouf.udp.lake.raw-access-label:}") String rawAccessLabel,@Value("${ouf.udp.lake.tenant-id:}") String tenantId){this.db=db;this.json=json;this.contracts=contracts;this.lake=lake;this.transactions=transactions;this.lakeRequired=lakeRequired;this.rawRetentionDays=rawRetentionDays;this.rawRetentionClass=rawRetentionClass;this.rawAccessLabel=rawAccessLabel;this.tenantId=tenantId;}
  public Receipt accept(Map<String,Object> payload){
    if(payload.containsKey(RowPropertyProvenance.KEY) && !payload.containsKey("apiObservation"))
      throw new RowPropertyProvenance.Failure("UDP_PROPERTY_PROVENANCE_ROUTE_REQUIRED",
          "La provenienza della riga richiede il percorso rc3-row-v1.");
    return acceptValidatedRoute(payload,false);
  }
  public Receipt acceptRowV1(Map<String,Object> payload){
    if(RowPropertyProvenance.read(payload).isEmpty())throw RowPropertyProvenance.invalid();
    RowPropertyProvenance.publicationRef(payload);
    return acceptValidatedRoute(payload,true);
  }
  private Receipt acceptValidatedRoute(Map<String,Object> payload,boolean rowV1){
    if(payload.containsKey("codeResolutions") && (!executionEnabled || !deferred || !payload.containsKey("apiObservation")))
      throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_CODELIST_PROFILE_REQUIRED");
    if(payload.containsKey("codeResolutions") && CodelistV2Profiles.handoff(json.valueToTree(payload))
        && !(CodelistV2Profiles.thirdHandoff(json.valueToTree(payload))?codelistV3:codelistV2))
      throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,CodelistV2.UNSUPPORTED);
    validateShape(payload);
    boolean api=payload.containsKey("apiObservation");
    if(api && rowV1)
      throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_API_OBSERVATION_ROUTE_REQUIRED");
    var observation=api?ApiObservation.parse(payload):null;
    if(api && (tenantId.isBlank() || (payload.containsKey("tenantId") && !tenantId.equals(payload.get("tenantId")))))
      throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_API_TENANT_MISMATCH");
    String id=text(payload,"handoffId"),hash=text(payload,"contentHash");
    Map<String,Object> identity=object(payload,"sourceIdentity");
    String receipt="udp://handoffs/"+id;
    String encoded=encodeHandoff(payload,rowV1);
    var prior=storedHandoff(id,encoded,api);
    if(prior.isPresent())return duplicate(hash,prior.get());
    if(api)validateApiProvenance(payload);
    if(payload.containsKey("codeResolutions")){
      var refs=object(payload,"contractRefs");
      if(!db.sql("""
          select exists(select from ouf_udp.lot_profile where tenant_id=:t and source_id=:s and bundle_ref=:r
            and not revoked and jsonb_path_exists(bundle,'$.include[*].codelist.rule'))
          """).param("t",tenantId).param("s",text(identity,"sourceId")).param("r",text(refs,"bundleRef"))
          .query(Boolean.class).single())
        throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_CODELIST_PROFILE_REQUIRED");
    }
    if(rowV1){
      if(publications==null)throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,"UDP_RC3_ROW_V1_UNAVAILABLE");
      publications.resolveProvenance(payload);
    }
    SourceRaw sourceRaw=(executionEnabled || (observation!=null && "ABSENCE".equals(observation.kind())))
        ?verifySourceRaw(payload,identity,observation):null;
    UUID rawLakeObject=lakeRequired?storeRaw(payload,identity,encoded,id):null;
    return transactions.execute(status->{
      if(sourceRaw!=null)lockSourceRaw(sourceRaw);
      int inserted=db.sql("""
          insert into ouf_udp.handoff_intake(handoff_id,ingestion_run_id,ingestion_id,source_id,type_code,
            source_object_id,content_hash,payload_json,receipt_ref,raw_lake_object_id)
          values(:h,:r,:i,:s,:t,:o,:c,cast(:p as jsonb),:x,:lake)
          on conflict(handoff_id) do nothing
          """).param("h",id).param("r",text(payload,"ingestionRunId")).param("i",text(payload,"ingestionId"))
          .param("s",text(identity,"sourceId")).param("t",text(identity,"typeCode"))
          .param("o",text(identity,"sourceObjectId")).param("c",hash).param("p",encoded)
          .param("x",receipt).param("lake",rawLakeObject,Types.OTHER).update();
      if(inserted==0)return duplicate(hash,storedHandoff(id,encoded,api).orElseThrow());

      db.sql("insert into ouf_udp.materialization_job(job_id,handoff_id,api_tenant_id) values(gen_random_uuid(),:h,:tenant)")
          .param("h",id).param("tenant",api?tenantId:null,Types.VARCHAR).update();
      if(sourceRaw!=null){
        if(sourceRaw.segment()!=null)retainRaw(sourceRaw.segment().pack());
        db.sql("update ouf_udp.handoff_intake set source_raw_lake_object_id=:raw where handoff_id=:h")
            .param("raw",sourceRaw.id()).param("h",id).update();
        retainRaw(sourceRaw.id());
      }
      event(id,"HANDOFF_DURABLE",rawLakeObject==null?Map.of("receiptRef",receipt):
          Map.of("receiptRef",receipt,"rawLakeObjectId",rawLakeObject.toString()));
      return new Receipt(receipt,true,false);
    });
  }

  private Optional<Map<String,Object>> storedHandoff(String id,String encoded,boolean api){
    return db.sql("""
        select h.content_hash,h.receipt_ref,
          (h.payload_json=cast(:payload as jsonb) and (not :api or exists(
            select 1 from ouf_udp.materialization_job j where j.handoff_id=h.handoff_id
              and coalesce(j.api_tenant_id,:tenant)=:tenant))) payload_matches
        from ouf_udp.handoff_intake h where h.handoff_id=:h
        """).param("h",id).param("payload",encoded).param("api",api).param("tenant",tenantId)
        .query().listOfRows().stream().findFirst();
  }

  private UUID storeRaw(Map<String,Object> payload,Map<String,Object> identity,String encoded,String id){
    if(rawRetentionDays<=0||rawRetentionClass.isBlank()||rawAccessLabel.isBlank()||tenantId.isBlank())
      throw new IllegalStateException("UDP_LAKE_RETENTION_POLICY_REQUIRED");
    byte[] content=encoded.getBytes(StandardCharsets.UTF_8);
    var raw=lake.receive(LotContract.hash(List.of("handoff",tenantId,id)),RuntimeLakeApi.hash(content),
        content,tenantId,text(identity,"sourceId"),
        text(identity,"typeCode"),"RAW",rawRetentionClass,rawAccessLabel,
        OffsetDateTime.now().plusDays(rawRetentionDays),String.valueOf(payload.getOrDefault("correlationId",id)));
    if(!"VERIFIED".equals(raw.state()))throw new IllegalStateException("UDP_LAKE_RAW_NOT_VERIFIED");
    return raw.id();
  }

  Map<String,Object> decode(byte[] body){
    try{
      Map<String,Object> payload=json.readerFor(new TypeReference<Map<String,Object>>(){})
          .with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
          .without(JsonParser.Feature.INCLUDE_SOURCE_IN_LOCATION)
          .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .readValue(body);
      if(payload!=null)return payload;
    }catch(java.io.IOException unreadable){
      throw new RowPropertyProvenance.Failure("UDP_HANDOFF_JSON_INVALID","Il JSON dell’handoff non è valido.");
    }
    throw new RowPropertyProvenance.Failure("UDP_HANDOFF_JSON_INVALID","Il JSON dell’handoff non è valido.");
  }
  // The ingestion report is independent of the later HUMAN and Authorization messages.
  // Never infer page/offset from a lot ordinal or an event sequence.
  @org.springframework.transaction.annotation.Transactional
  public boolean recordLotPage(String tenant,ApiConflictOccurrences.Report report){
    if(!deferred)return false;
    ApiQuarantineService.lockSource(db,tenant,report.sourceId());
    var lot=db.sql("select candidate_id from ouf_udp.lot_observation where handoff_id=:h")
        .param("h",report.handoffId()).query(String.class).optional();
    if(lot.isEmpty())return false;
    var ref=report.occurrenceRef();
    if(ref==null || !ref.matches("api-page:[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}/[1-9][0-9]{0,18}/(?:0|[1-9][0-9]{0,3})")
        || report.itemSha256()==null || !report.itemSha256().matches("[a-f0-9]{64}"))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    var payload=db.sql("""
        select payload::text from ouf_udp.lot_readable_delivery where candidate_id=:id and handoff_id=:h
          and tenant_id=:t and source_id=:s
          and payload->>'ingestionRunId'=:run
        """).param("id",lot.get()).param("h",report.handoffId()).param("t",tenant).param("s",report.sourceId())
        .param("run",report.ingestionRunId()).query(String.class)
        .optional().orElseThrow(()->new ResponseStatusException(HttpStatus.FORBIDDEN));
    var stored=LotContract.read(payload);
    if(!report.itemSha256().equals(stored.at("/apiObservation/itemSha256").textValue())){
      boolean known=db.sql("""
          select exists(select from ouf_udp.lot_page_evidence where candidate_id=:id and handoff_id=:h and occurrence_ref=:o)
          """).param("id",lot.get()).param("h",report.handoffId()).param("o",ref).query(Boolean.class).single();
      throw new ResponseStatusException(known?HttpStatus.CONFLICT:HttpStatus.FORBIDDEN);
    }
    if(report.envelope()!=null && !LotContract.hash(report.envelope()).equals(LotContract.hash(stored)))
      throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_HANDOFF_EVIDENCE_CONFLICT");
    db.sql("""
        insert into ouf_udp.lot_page_evidence(candidate_id,handoff_id,occurrence_ref,item_sha256)
        values(:id,:h,:o,:sha) on conflict do nothing
        """).param("id",lot.get()).param("h",report.handoffId()).param("o",ref).param("sha",report.itemSha256()).update();
    return true;
  }

  // Ingestion accepts an outcome without an object only for a withdrawal.
  private static final String IDENTITY="""
      case when x.urban_object_id is not null or x.outcome='RETIRED' then x.urban_object_id else (
        select coalesce(e.urban_id,d.urban_id) from ouf_udp.lot_delivery d
          left join ouf_udp.lot_source_event e using(candidate_id,handoff_id)
        where d.candidate_id=%s.candidate_id and d.handoff_id=x.handoff_id) end
      """;
  Map<String,Object> outcomes(String tenant,String source,String run,long after,int limit){
    String feed=deferred ? """
        (select * from ouf_udp.api_handoff_outcome_feed
         union all select position,handoff_id,tenant_id,source_id,ingestion_run_id,source_object_id,revision,outcome,%1$s
           from ouf_udp.lot_final x where exists(
             select from ouf_udp.lot_readable_delivery d where d.candidate_id=x.candidate_id and d.handoff_id=x.handoff_id offset 0)
         -- A grouped lot has a contiguous block: its page is read by place, never by a scan of the lot.
         union all select b.results_from+x.ordinal,x.handoff_id,x.tenant_id,x.source_id,x.ingestion_run_id,x.source_object_id,
             x.revision,x.outcome,%2$s
           from ouf_udp.lot_build b join ouf_udp.lot_candidate c on c.id=b.candidate_id cross join lateral (
             select * from ouf_udp.lot_build_result r where r.visible_hash=b.visible_hash and r.ordinal>:after-b.results_from
               and exists(select from ouf_udp.lot_readable_delivery d where d.candidate_id=b.candidate_id and d.handoff_id=r.handoff_id offset 0)
             order by r.ordinal limit :lim) x
           where b.state='PUBLISHED' and b.results>0 and c.lot->>'ingestionRunId'=:run) f
        """.formatted(IDENTITY.formatted("x"),IDENTITY.formatted("b")) : "ouf_udp.api_handoff_outcome_feed";
    var rows=db.sql("""
        select position,handoff_id as "handoffId",outcome,source_object_id as "sourceObjectId",
          revision::text as "sourceRevision",urban_object_id as "urbanObjectId"
        from %s where tenant_id=:tenant and source_id=:s and ingestion_run_id=:run
          and position>:after order by position limit :lim
        """.formatted(feed)).param("tenant",tenant).param("s",source).param("run",run).param("after",after).param("lim",limit+1).query().listOfRows();
    boolean more=rows.size()>limit;
    var items=more?rows.subList(0,limit):rows;
    return Map.of("schema","ouf.udp-handoff-outcomes.v1","items",items,"hasMore",more,
        "nextAfter",items.isEmpty()?after:items.getLast().get("position"));
  }
  @org.springframework.beans.factory.annotation.Autowired private ServingSnapshot snapshots;
  public Map<String,Object> handoff(String id){
    return ServingSnapshot.read(snapshots,null,true,()->handoffView(id));
  }

  private Map<String,Object> handoffView(String id){
    if(deferred && id.matches("api:[0-9a-f]{64}")){
      var lot=db.sql("""
          select d.candidate_id as _candidate,d.handoff_id,d.source_id,d.payload->>'ingestionRunId' as ingestion_run_id,
            d.payload->>'ingestionId' as ingestion_id,d.item->>'typeCode' as type_code,
            d.item->>'sourceObjectId' as source_object_id,d.payload->>'contentHash' as content_hash,
            d.receipt::text as receipt_ref,case when d.state='HELD' then 'QUARANTINED'
              when f.outcome is not null then 'PROCESSED' else 'DURABLE' end as state,
            d.reason as failure_code,f.outcome,e.reason as row_reason
          from ouf_udp.lot_readable_delivery d left join ouf_udp.lot_result f using(candidate_id,handoff_id)
          left join ouf_udp.lot_source_event e using(candidate_id,handoff_id)
          where d.candidate_id=(select candidate_id from ouf_udp.lot_observation where handoff_id=:h) and d.handoff_id=:h and d.tenant_id=:t and jsonb_exists(d.payload,'apiObservation')
          """).param("h",id).param("t",tenantId).query().listOfRows();
      if(!lot.isEmpty()){
        var result=new LinkedHashMap<>(lot.getFirst());
        var candidate=result.remove("_candidate");
        ServingSnapshot.check(()->{
          boolean visible=db.sql("""
              select exists(select from ouf_udp.lot_readable_delivery d join ouf_udp.lot_observation o using(candidate_id,handoff_id)
                where d.candidate_id=:candidate and d.handoff_id=:id and d.tenant_id=:tenant)
              """).param("candidate",candidate).param("id",id).param("tenant",tenantId).query(Boolean.class).single();
          if(!visible)throw new ResponseStatusException(HttpStatus.NOT_FOUND,"UDP_HANDOFF_NOT_FOUND");
        });
        if(result.get("outcome")==null)result.remove("outcome");
        // Why this row alone was not applied. A failure code would stop the whole lot in Ingestion.
        if(result.get("row_reason")==null)result.remove("row_reason");
        result.put("conclusions",db.sql("""
            select c.decision_ref::text as "decisionRef",c.disposition,c.occurrence_ref as "occurrenceRef",
              c.item_sha256 as "itemSha256"
            from ouf_udp.lot_conclusion c join ouf_udp.governance_audit a on a.audit_id=c.decision_ref
            join ouf_udp.lot_human_approval u using(decision_ref,handoff_id,occurrence_ref)
            join ouf_udp.lot_page_evidence p using(candidate_id,handoff_id,occurrence_ref,item_sha256)
            join ouf_udp.lot_control ctl on ctl.decision_ref=c.decision_ref and ctl.kind='decision'
            where c.handoff_id=:h and a.tenant_id=:t and a.actor_type='HUMAN' and a.outcome='APPROVED'
              and a.capability=:approval and a.action=c.disposition
              and (c.disposition<>'APPLIED' or exists(select from ouf_udp.lot_result f
                where f.candidate_id=c.candidate_id and f.handoff_id=c.handoff_id and f.outcome<>'CONFLICT'))
            order by ctl.received_at,c.decision_ref
            """).param("h",id).param("t",tenantId).param("approval",ApiQuarantineService.APPROVE).query().listOfRows());
        return result;
      }
      if(db.sql("select exists(select from ouf_udp.lot_observation where handoff_id=:h)")
          .param("h",id).query(Boolean.class).single())
        throw new ResponseStatusException(HttpStatus.NOT_FOUND,"UDP_HANDOFF_NOT_FOUND");
    }
    var row=db.sql("""
        select h.handoff_id,h.ingestion_run_id,h.ingestion_id,h.source_id,h.type_code,h.source_object_id,
          h.content_hash,h.receipt_ref,h.raw_lake_object_id,h.state,h.received_at,h.processed_at,h.failure_code,
          coalesce((select outcome from ouf_udp.api_conflict_resolution r where r.handoff_id=h.handoff_id),
            (select outcome from ouf_udp.api_handoff_outcome a where a.handoff_id=h.handoff_id)) as outcome,
          j.job_id,j.state job_state,j.api_semantics,
          coalesce(j.api_provenance_quarantine_code,j.safe_failure_code) job_code,
        """+SemanticReferenceFailure.RETAINED_DETAIL_SQL+"""
          reference_failure from ouf_udp.handoff_intake h left join ouf_udp.materialization_job j using(handoff_id)
          where h.handoff_id=:id and (j.api_semantics is not true or coalesce(j.api_tenant_id,:tenant)=:tenant)
        """).param("id",id).param("tenant",tenantId).query().listOfRows().stream().findFirst()
        .orElseThrow(()->new ResponseStatusException(HttpStatus.NOT_FOUND,"UDP_HANDOFF_NOT_FOUND"));
    var view=new LinkedHashMap<>(row);
    if(Boolean.TRUE.equals(view.remove("api_semantics"))){
      if(Set.of("QUARANTINED","FAILED").contains(view.get("job_state")))view.put("state",view.get("job_state"));
      view.put("failure_code",view.get("job_code"));
      var conclusions=conclusions(id,"SUCCEEDED".equals(view.get("job_state")) && view.get("outcome")!=null
          && !"CONFLICT".equals(view.get("outcome")));
      if (!conclusions.isEmpty()) view.put("conclusions",conclusions);
      if (openConflict(id)) {
        view.put("state","QUARANTINED");
        view.put("failure_code","UDP_EVENT_CONFLICT");
      }
    }else view.remove("job_id");
    view.remove("job_state");
    if(view.get("outcome")==null)view.remove("outcome");
    Object reason=view.remove("job_code");
    if(view.remove("reference_failure") instanceof String detail){
      view.put("failure_code",reason);
      try{view.put("referenceFailure",json.readTree(detail));}
      catch(java.io.IOException malformed){throw new IllegalStateException("UDP_STORED_JSON_INVALID");}
    }
    return view;
  }
  private List<Map<String,Object>> conclusions(String id,boolean applied){
    return db.sql("""
        with decisions as (
          select d.decision_id,d.decided_at,d.action
          from ouf_udp.api_quarantine_decision d where d.handoff_id=:h and d.tenant_id=:tenant
          union
          select d.decision_id,d.decided_at,d.action
          from ouf_udp.api_epoch_transition e join ouf_udp.api_quarantine_decision d using(decision_id)
          join ouf_udp.handoff_intake h on h.handoff_id=:h and h.source_id=e.source_id
          where e.tenant_id=:tenant and e.accepted_epoch=h.payload_json#>>'{apiObservation,epoch}'
            and exists(select 1 from ouf_udp.handoff_event v where v.handoff_id=h.handoff_id
              and v.safe_detail->>'safeFailureCode'='UDP_SOURCE_EPOCH_CHANGED')
          union
          select d.decision_id,d.decided_at,'GEOMETRY_AUTHORITY'
          from ouf_udp.human_geometry_decision d join ouf_udp.spatial_resolution_issue i using(issue_id)
          join ouf_udp.urban_object_record u on u.urban_object_id=d.urban_object_id
          where i.handoff_id=:h and u.tenant_id=:tenant
        ), results as (
          select decision_id,decided_at,
            case when action in ('DISCARD','KEEP_PRIOR') then 'TERMINAL_DISCARD'
                 when :applied and row_number() over(order by decided_at desc,decision_id desc)=1 then 'APPLIED'
                 else 'RETRY_AUTHORIZED' end disposition,
            null::text occurrence_ref,null::text item_sha256
          from decisions
          union all
          select d.decision_id,a.occurred_at,
            case when d.correction_handoff is null then 'TERMINAL_DISCARD'
                 when r.handoff_id is not null then 'APPLIED'
                 else 'RETRY_AUTHORIZED' end,c.occurrence_ref,c.item_sha256
          from ouf_udp.api_conflict_occurrence_discard d join ouf_udp.api_conflict_occurrence c using(occurrence_ref)
          join ouf_udp.governance_audit a on a.audit_id=d.decision_id
          left join ouf_udp.api_conflict_resolution r on r.handoff_id=d.correction_handoff
          where c.handoff_id=:h and c.tenant_id=:tenant
        )
        select decision_id::text "decisionRef",disposition,occurrence_ref "occurrenceRef",item_sha256 "itemSha256"
        from results order by decided_at,decision_id
        """).param("h",id).param("tenant",tenantId).param("applied",applied).query().listOfRows();
  }

  private boolean openConflict(String id){
    return db.sql("""
        select exists(select 1 from ouf_udp.api_conflict_occurrence c where c.handoff_id=:h and c.tenant_id=:tenant and
        """+ApiConflictOccurrences.OPEN+")").param("h",id).param("tenant",tenantId).query(Boolean.class).single();
  }

  private SourceRaw verifySourceRaw(Map<String,Object> payload,Map<String,Object> identity,ApiObservation observation){
    var raw=sourceRaw(payload,identity);
    if (observation!=null && "ABSENCE".equals(observation.kind())) {
      if (!raw.hash().equals("sha256:"+observation.hash())) throw absenceMismatch();
      var segment=compactedSegment(raw);
      verifyAbsenceProof(readRaw(raw,segment),identity,observation);
      return new SourceRaw(raw.id(),raw.state(),raw.locator(),segment);
    }
    return new SourceRaw(raw.id(),raw.state(),raw.locator(),"COMPACTED".equals(raw.state())?lake.verifyCompacted(raw):null);
  }

  private void validateShape(Map<String,Object> payload){
    if(payload.containsKey("codeResolutions"))LotContract.validatePayload(contracts,json.valueToTree(payload));
    else contracts.validate("/contracts/rc3/ingestion/handoff-payload-v1.json",payload);
  }
  void validateApiEnvelope(Map<String,Object> payload){
    validateShape(payload);
    validateApiProvenance(payload);
    ApiObservation.parse(payload);
    if (payload.containsKey("tenantId") && !tenantId.equals(payload.get("tenantId")))
      throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_API_TENANT_MISMATCH");
  }

  private void validateApiProvenance(Map<String,Object> payload){
    if(!payload.containsKey(RowPropertyProvenance.KEY))return;
    if(!apiProvenanceEnabled)
      throw new RowPropertyProvenance.Failure("UDP_PROPERTY_PROVENANCE_DISABLED",
          "La provenienza API della riga non è abilitata.");
    RowPropertyProvenance.validateApiHandoff(payload);
  }

  LakeCatalogRepository.LakeObject sourceRaw(Map<String,Object> payload,Map<String,Object> identity){
    return sourceRaw(payload,identity,false);
  }

  /**
   * In a grouped lot the reference is the whole acquisition, excluded rows and columns included. It proves the origin and
   * nothing else: the content of the element is the record of its row, and lotRaw and readRaw refuse the original.
   */
  LakeCatalogRepository.LakeObject sourceRaw(Map<String,Object> payload,Map<String,Object> identity,boolean bulk){
    return sourceRaw(payload,identity,bulk,lakeCatalog::get);
  }

  Map<UUID,LakeCatalogRepository.LakeObject> originals(UUID[] ids,Map<UUID,LakeCatalogRepository.Segment> segments){
    return lakeCatalog.originals(ids,segments);
  }

  LakeCatalogRepository.LakeObject sourceRaw(Map<String,Object> payload,Map<String,Object> identity,boolean bulk,
                                             java.util.function.Function<UUID,LakeCatalogRepository.LakeObject> lookup){
    String ref=text(payload,"rawObjectRef");if(!ref.startsWith("lake://"))throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_RAW_REFERENCE_REQUIRED");
    UUID id;try{id=UUID.fromString(ref.substring(7));}catch(IllegalArgumentException e){throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_RAW_REFERENCE_INVALID");}
    var raw=lookup.apply(id);
    if(raw==null||!tenantId.equals(raw.tenant())||!text(identity,"sourceId").equals(raw.source())||bulk!=LakeOriginals.TYPE.equals(raw.type())||!(bulk?LakeOriginals.referenced(db,raw,text(payload,"ingestionRunId")):text(identity,"typeCode").equals(raw.type()))||!"RAW".equals(raw.tier())||!Set.of("VERIFIED","COMPACTED").contains(raw.state()))throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_RAW_REFERENCE_NOT_VERIFIED");
    return raw;
  }

  LakeCatalogRepository.Segment compactedSegment(LakeCatalogRepository.LakeObject raw){
    return "COMPACTED".equals(raw.state())?lakeCatalog.compactedSegment(raw):null;
  }

  JsonNode lotRaw(LakeCatalogRepository.LakeObject raw){
    return lotRaw(raw,compactedSegment(raw));
  }

  JsonNode lotRaw(LakeCatalogRepository.LakeObject raw,LakeCatalogRepository.Segment segment){
    var bytes=lake.readSourceRaw(raw,segment);
    try{
      return LotContract.JSON.reader().with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).readTree(bytes);
    }catch(java.io.IOException malformed){throw LotContract.invalid();}
  }

  JsonNode readRaw(LakeCatalogRepository.LakeObject raw,LakeCatalogRepository.Segment segment){
    byte[] content=lake.readSourceRaw(raw,segment);
    try {
      return json.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
          DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY).readTree(content);
    } catch(java.io.IOException e) {
      throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_RAW_JSON_INVALID");
    }
  }

  static void verifyAbsenceProof(JsonNode proof,Map<String,Object> identity,ApiObservation observation){
    if (proof==null || !proof.isObject()) throw absenceMismatch();
    var generation=proof.path("generation");
    if (proof.size()!=8 || !"ouf.absence-proof.v1".equals(proof.path("schema").textValue())
        || !"ABSENCE".equals(proof.path("op").textValue())
        || !text(identity,"sourceObjectId").equals(proof.path("sourceObjectId").textValue())
        || !text(identity,"sourceRevision").equals(proof.path("lastRevision").textValue())
        || !generation.isIntegralNumber() || !generation.canConvertToLong()
        || !Objects.equals(observation.generation(),generation.longValue())
        || !proof.path("snapshotId").isTextual() || proof.path("snapshotId").textValue().isBlank()
        || !proof.path("manifestSha256").isTextual() || !proof.path("manifestSha256").textValue().matches("[a-f0-9]{64}")
        || !proof.path("snapshotAt").isTextual()) throw absenceMismatch();
    try {
      if (!observation.snapshotAt().isEqual(OffsetDateTime.parse(proof.path("snapshotAt").textValue())))
        throw absenceMismatch();
    } catch(java.time.format.DateTimeParseException malformed) {
      throw absenceMismatch();
    }
  }

  private static ResponseStatusException absenceMismatch(){
    return new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_API_ABSENCE_PROOF_MISMATCH");
  }
  private record SourceRaw(UUID id,String state,String locator,LakeCatalogRepository.Segment segment){}

  void lockEvidenceRaw(LakeCatalogRepository.LakeObject raw,LakeCatalogRepository.Segment segment){
    lockSourceRaw(new SourceRaw(raw.id(),raw.state(),raw.locator(),segment));
    if(!Objects.equals(segment,compactedSegment(raw)))
      throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_RAW_REFERENCE_CHANGED");
  }

  void retainEvidenceRaw(LakeCatalogRepository.LakeObject raw,LakeCatalogRepository.Segment segment){
    lockEvidenceRaw(raw,segment);
    retainRaw(raw.id());
    if(segment!=null)retainRaw(segment.pack());
  }

  void admitCorrection(String id,String tenant,Map<String,Object> envelope,LakeCatalogRepository.LakeObject raw){
    var payload=new HashMap<>(envelope);
    payload.put("handoffId",id);
    var identity=object(payload,"sourceIdentity");
    String receipt="udp://handoffs/"+id;
    retainEvidenceRaw(raw,compactedSegment(raw));
    db.sql("""
        insert into ouf_udp.handoff_intake(handoff_id,ingestion_run_id,ingestion_id,source_id,type_code,source_object_id,
          content_hash,payload_json,receipt_ref,source_raw_lake_object_id)
        values(:h,:r,:i,:s,:t,:o,:hash,cast(:p as jsonb),:receipt,:raw)
        """).param("h",id).param("r",text(payload,"ingestionRunId")).param("i",text(payload,"ingestionId"))
        .param("s",text(identity,"sourceId")).param("t",text(identity,"typeCode")).param("o",text(identity,"sourceObjectId"))
        .param("hash",text(payload,"contentHash")).param("p",write(payload)).param("receipt",receipt).param("raw",raw.id()).update();
    db.sql("insert into ouf_udp.materialization_job(job_id,handoff_id,api_tenant_id) values(gen_random_uuid(),:h,:tenant)")
        .param("h",id).param("tenant",tenant).update();
    event(id,"HANDOFF_DURABLE",Map.of("receiptRef",receipt));
  }
  private void lockSourceRaw(SourceRaw raw){
    lockLocator(raw.id(),raw.state(),raw.locator());
    if(raw.segment()!=null)lockLocator(raw.segment().pack(),raw.segment().state(),raw.segment().catalogLocator());
  }
  private void lockLocator(UUID id,String state,String locator){
    if(db.sql("select 1 from ouf_udp.lake_object where lake_object_id=:id and state=:state and locator=:locator for update")
        .param("id",id).param("state",state).param("locator",locator).query(Integer.class).optional().isEmpty())
      throw new IllegalStateException("UDP_RAW_REFERENCE_NOT_VERIFIED");
  }
  private void retainRaw(UUID id){
    db.sql("update ouf_udp.lake_object set blocking_lineage_refs=blocking_lineage_refs+1,state_version=state_version+1 where lake_object_id=:id")
        .param("id",id).update();
  }
  private Receipt duplicate(String hash,Map<String,Object> existing){if(!hash.equals(existing.get("content_hash"))||!Boolean.TRUE.equals(existing.get("payload_matches")))throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_HANDOFF_IDEMPOTENCY_CONFLICT");return new Receipt(String.valueOf(existing.get("receipt_ref")),true,true);}
  private void event(String id,String type,Map<String,Object> detail){db.sql("insert into ouf_udp.handoff_event(event_id,handoff_id,event_type,safe_detail) values(gen_random_uuid(),:h,:t,cast(:d as jsonb))").param("h",id).param("t",type).param("d",write(detail)).update();}
  private String encodeHandoff(Map<String,Object> payload,boolean rowV1){
    if(!rowV1)return write(payload);
    try{return json.writer().with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).writeValueAsString(payload);}
    catch(JsonProcessingException invalid){throw RowPropertyProvenance.invalid();}
  }
  private String write(Object v){try{return json.writeValueAsString(v);}catch(JsonProcessingException e){throw new IllegalArgumentException("UDP_JSON_INVALID",e);}}
  @SuppressWarnings("unchecked") static Map<String,Object> object(Map<String,Object> map,String key){return (Map<String,Object>)map.get(key);}static String text(Map<String,Object> map,String key){return String.valueOf(map.get(key));}
  public record Receipt(String receiptRef,boolean durable,boolean duplicate){}
}
