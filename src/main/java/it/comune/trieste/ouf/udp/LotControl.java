package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotCompatibility.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Private owner inbox. The path selects the authenticated producer, never a body claim. */
@RestController
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotControl implements org.springframework.beans.factory.SmartInitializingSingleton, CsvOwnerFailures.DatabaseHandler {
  private final RuntimeIntakeAuthorization auth;
  private final LotContract contract;
  private final JdbcClient db;
  private final TransactionTemplate tx;

  LotControl(RuntimeIntakeAuthorization auth,LotContract contract,JdbcClient db,TransactionTemplate tx){
    this.auth=auth;
    this.contract=contract;
    this.db=db;
    this.tx=tx;
  }

  @Override public void afterSingletonsInstantiated(){
    if(!permitsNotBefore.isBlank())try{OffsetDateTime.parse(permitsNotBefore);}
    catch(java.time.DateTimeException malformed){throw new IllegalStateException("UDP_PERMITS_NOT_BEFORE_INVALID");}
    if(udpReader.isBlank() || ingestionReader.isBlank() || udpReader.equals(ingestionReader))
      throw new IllegalStateException("UDP_MAPPING_READER_INVALID");
  }

  static final String PATH="/api/internal/v1/udp/lot-control/{producer:ONBOARDING|AUTHORIZATION}/{kind:install|decision}";
  static final String ROW="/api/internal/v1/udp/row-model/{producer:onboarding|authorization}/{kind:withdrawals|decisions|visibility|open-data}";
  @org.springframework.beans.factory.annotation.Autowired(required=false) OpenDataState openData;
  @org.springframework.beans.factory.annotation.Autowired(required=false) CsvComparison versions;
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.mapping-reader:}") String udpReader="";
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.ingestion-workload:}") String ingestionReader="";
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.deferred-visibility.draining:false}") boolean draining;
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.deferred-visibility.csv-max-rows:10000}") int csvMaxRows=10000;
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.visibility.enabled:false}") boolean visibility;
  /** The same text that every connection receives: a wrong one must stop the start, not each reading. */
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.permits-not-before:}") String permitsNotBefore="";

  static String admit(RuntimeIntakeAuthorization auth,HttpServletRequest request,String producer,String kind){
    String capability=switch(producer+"/"+kind){
      case "onboarding/withdrawals","onboarding/decisions","onboarding/visibility","onboarding/open-data","authorization/decisions" ->
          "ouf.udp."+producer+"."+kind+".write";
      case "ONBOARDING/install","AUTHORIZATION/decision" ->
          "ouf.udp.lot."+producer.toLowerCase(Locale.ROOT)+"."+kind;
      default -> throw forbidden();
    };
    auth.admitOwner(request,producer.toUpperCase(Locale.ROOT),capability);
    return capability;
  }

  private static ResponseStatusException forbidden(){return new ResponseStatusException(HttpStatus.FORBIDDEN);}

  @PostMapping(path={PATH,ROW},consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> receive(@PathVariable("producer") String producer,@PathVariable("kind") String kind,
                            HttpServletRequest request){
    try{
      return dispatch(producer,kind,request,false);
    }catch(OpenDataState.Problem problem){
      return ResponseEntity.status(problem.status).cacheControl(CacheControl.noStore())
          .body(Map.of("status","REJECTED","code",problem.getMessage()));
    }catch(ExpiredCheck expired){
      return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).cacheControl(CacheControl.noStore())
          .header(HttpHeaders.RETRY_AFTER,"5").build();
    }
  }

  @PostMapping(path={PATH+"/lookup",ROW+"/lookup"},consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> lookup(@PathVariable("producer") String producer,@PathVariable("kind") String kind,
                           HttpServletRequest request){
    return dispatch(producer,kind,request,true);
  }

  static byte[] boundedBody(HttpServletRequest request,int max){
    return boundedBody(request,max,false);
  }
  static byte[] boundedBody(HttpServletRequest request,int max,boolean retryRead){
    if(request.getContentLengthLong()>max)throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE);
    try{
      byte[] bytes=request.getInputStream().readNBytes(max+1);
      if(bytes.length>max)throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE);
      return bytes;
    }catch(java.io.IOException unreadable){
      if(retryRead)throw new CsvComparison.Wait(5);
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    }
  }

  private ResponseEntity<?> dispatch(String producer,String kind,HttpServletRequest request,boolean lookup){
    boolean internet="open-data".equals(kind);
    if(internet && (openData==null || !openData.enabled()))throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    String cap=admit(auth,request,producer,kind);
    if(auth.ownerBound(request) && "decision".equals(kind))throw forbidden();
    // Switched off, it waits: the owner repeats the same message later.
    if("visibility".equals(kind) && !visibility)throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
    var bytes=boundedBody(request,lookup?Visibility.LOOKUP_BYTES:switch(kind){
      case "install" -> LotOccurrence.bodyLimit(csvMaxRows);
      case "visibility","open-data" -> Visibility.EVENT_BYTES;
      default -> 65536;
    });
    var body=decode(bytes);
    if(!lookup && "install".equals(kind) && (body.path("asset").has("version") || body.at("/candidate/asset").has("version"))){
      if(versions==null)throw new CsvComparison.Refusal("CSV_VERSION_DISABLED");
      CsvComparison.asset(body.path("asset"));
      CsvComparison.require(body.path("asset").equals(body.at("/candidate/asset")),"CSV_DRIFT");
    }
    if(!lookup && "install".equals(kind) && CsvColumnAccess.enabled(body.at("/candidate/mapping"))
        && !auth.ownerBound(request))throw forbidden();
    String source=str(body,"sourceId"),tenant=str(body,"tenant"),event=uuid(body,"eventId");
    check(request.getQueryString()==null && Collections.list(request.getHeaders("Idempotency-Key")).equals(List.of(event)));
    if(lookup && (internet || "visibility".equals(kind)))exact(body,"eventId","bodyHash","tenant","sourceId","bundleRef");
    else if(lookup)exact(body,"eventId","bodyHash","tenant","sourceId");
    String run=!lookup && "decision".equals(kind)?uuid(body,"ingestionRunId"):null;
    if(!lookup || !"decision".equals(kind))authorize(request,cap,tenant,source,run);
    String digest=lookup?str(body,"bodyHash"):hash(body);
    check(digest.matches("sha256:[a-f0-9]{64}"));
    if(internet || "visibility".equals(kind)){
      var receipt=tx.execute(status->visibility(body,digest,lookup,internet,request,()->authorize(request,cap,tenant,source,null)));
      return ResponseEntity.status(receipt==null?409:200).cacheControl(CacheControl.noStore()).body(receipt);
    }
    String channel=switch(kind){
      case "withdrawals" -> "withdrawal";
      case "decisions" -> "authority";
      default -> kind;
    };
    var incoming=new Event(producer.toUpperCase(Locale.ROOT),channel,UUID.fromString(event),tenant,source,
        lookup?null:str(body,"bundleRef"),digest,body);
    Map<String,Object> ack;
    try{
      ack=tx.execute(status->apply(incoming,lookup,request,cap,bytes));
    }catch(IllegalArgumentException | FrozenContractValidator.ContractViolation invalid){
      if("install".equals(kind) && body.path("asset").has("version"))throw new CsvComparison.Refusal("CSV_DRIFT");
      throw invalid;
    }
    if(body.path("asset").has("version") && ack!=null && ack!=NOT_CURRENT && ack.containsKey("code"))return CsvVersionApi.rejected((String)ack.get("code"));
    if(ack==null)return ResponseEntity.status(409).cacheControl(CacheControl.noStore()).build();
    if(ack==NOT_CURRENT)return ResponseEntity.status(409).cacheControl(CacheControl.noStore()).body(ack);
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(ack);
  }

  private JsonNode visibility(JsonNode body,String digest,boolean lookup,boolean internet,HttpServletRequest request,Runnable authorized){
    String tenant=str(body,"tenant"),source=str(body,"sourceId");
    ApiQuarantineService.lockSource(db,tenant,source);
    boolean owner=auth.ownerBound(request);
    if(owner){
      authorized.run();
      RuntimeIntakeAuthorization.beforeCommit(authorized);
    }
    var state=new Visibility(db);
    var answer=internet?openData.receive(body,digest,lookup):lookup?state.lookup(body,digest):state.receive(body,digest);
    // That a publication is not here is an answer too: a restored copy may have lost it.
    if(owner && !(lookup && answer!=null && answer.get("state").isNull()))
      CsvRunAuthority.requireOwner(db,tenant,source,str(body,"bundleRef"));
    return answer;
  }

  private void authorize(HttpServletRequest request,String cap,String tenant,String source,String run){
    if(!tenant.equals(auth.require(request,cap,source,run)))throw forbidden();
  }

  private record Event(String producer,String kind,UUID id,String tenant,String source,String ref,
                       String digest,JsonNode body){
    Map<String,Object> ack(UUID receipt,boolean duplicate){
      return Map.of("eventId",id.toString(),"bodyHash",digest,"receiptRef",receipt.toString(),"duplicate",duplicate);
    }
    void shape(String... extra){
      var keys=new ArrayList<>(List.of("eventId","tenant","sourceId","bundleRef"));
      keys.addAll(List.of(extra));
      exact(body,keys.toArray(String[]::new));
    }
    long number(String name,long min){
      var value=body.path(name);
      check(value.isIntegralNumber() && value.longValue()>=min);
      return value.longValue();
    }
  }

  // Refused and not recorded: the owner can use the same sequence number again.
  private static final Map<String,Object> NOT_CURRENT=Map.of("code","UDP_AUTHORITY_NOT_CURRENT");

  private Map<String,Object> apply(Event e,boolean lookup,HttpServletRequest request,String cap,byte[] bytes){
    db.sql("select pg_advisory_xact_lock(hashtextextended(:k,0))")
        .param("k","lot-control:"+e.producer()+":"+e.id()).query().singleRow();
    if(!lookup && "install".equals(e.kind()) && e.body().path("asset").has("version"))
      versions.fence(e.body().get("asset"));
    ApiQuarantineService.lockSource(db,e.tenant(),e.source());
    var matches=db.sql("""
        select * from ouf_udp.lot_receipts where producer=:p and event_id=:id
        """).param("p",e.producer()).param("id",e.id()).query().listOfRows();
    if(matches.size()>1)throw forbidden();
    var previous=matches.stream().findFirst();
    if(auth.ownerBound(request)){
      Runnable check=()->authorize(request,cap,e.tenant(),e.source(),null);
      check.run();
      RuntimeIntakeAuthorization.beforeCommit(check);
      // A negative event can arrive before CHECK. Never lose that veto for lack of a reservation.
      String ref=lookup?previous.map(row->(String)row.get("bundle_ref")).orElse(null):e.ref();
      boolean veto=!lookup && ("withdrawal".equals(e.kind()) || "authority".equals(e.kind())
          && e.body().path("allowed").isBoolean() && !e.body().get("allowed").booleanValue());
      if(ref!=null){
        boolean negative=veto || lookup && ("withdrawal".equals(e.kind()) || "authority".equals(e.kind())
            && db.sql("""
                select exists(select from ouf_udp.lot_v62 where producer=:p and event_id=:id
                  and wire_body::jsonb->>'allowed'='false')
                """).param("p",e.producer()).param("id",e.id()).query(Boolean.class).single());
        if(negative){
          if(db.sql("""
              select exists(select from ouf_udp.lot_attestation where tenant_id=:t and source_id=:s
                and bundle_ref=:r and capabilities->>'sourceBinding' is distinct from 'OWNER')
              """).param("t",e.tenant()).param("s",e.source()).param("r",ref).query(Boolean.class).single())
            throw forbidden();
        }else CsvRunAuthority.requireOwner(db,e.tenant(),e.source(),ref);
      }
    }
    if(lookup && "decision".equals(e.kind())){
      // The four-field lookup carries no run. Absence needs an unrestricted source grant.
      String run=previous.map(row->Objects.toString(row.get("decision_run"),null)).orElse(null);
      authorize(request,cap,e.tenant(),e.source(),run);
    }
    if(previous.isPresent()){
      var row=previous.get();
      if(!e.tenant().equals(row.get("tenant_id")) || !e.source().equals(row.get("source_id")))throw forbidden();
      if("decision".equals(row.get("kind")) && (!"decision".equals(e.kind()) || row.get("decision_run")==null
          || !lookup && !row.get("decision_run").toString().equals(str(e.body(),"ingestionRunId"))))throw forbidden();
      if(!e.kind().equals(row.get("kind")) || !e.digest().equals(row.get("body_hash"))){
        // Scope a collision to the committed resource. An I-only record grants no U authority.
        if(!lookup && "authority".equals(e.kind()) && applies(e))fault(e,false);
        if(Boolean.FALSE.equals(row.get("applies")))return null;
        return fault(e,"withdrawal".equals(row.get("kind")) || "withdrawal".equals(e.kind()),
            (String)row.get("bundle_ref"));
      }
      if(Set.of("install","decision").contains(e.kind())){
        requireReady(e.tenant(),e.source(),(String)row.get("bundle_ref"));
        if("decision".equals(e.kind()) && !db.sql("""
            select exists(select from ouf_udp.lot_conclusion c cross join lateral (select * from ouf_udp.lot_readable_delivery x
                where x.candidate_id=c.candidate_id and x.handoff_id=c.handoff_id offset 0) d
              where c.decision_ref=:id and d.tenant_id=:t and d.source_id=:s and d.payload#>>'{contractRefs,bundleRef}'=:r)
            """).param("id",row.get("decision_ref")).param("t",e.tenant())
            .param("s",e.source()).param("r",row.get("bundle_ref")).query(Boolean.class).single())throw forbidden();
      }
      return e.ack((UUID)row.get("receipt_ref"),true);
    }
    if(lookup)return Map.of("status","ABSENT","eventId",e.id().toString(),"bodyHash",e.digest());
    var b=e.body();
    OffsetDateTime effective=null;
    UUID version=null;
    Long seq=null,number=null,revision=null,head=null;
    UUID receipt=UUID.randomUUID();
    boolean revoke=false;
    switch(e.kind()){
      case "withdrawal" -> {
        e.shape("sequence","version","effectiveAt");
        seq=e.number("sequence",1);
        version=UUID.fromString(uuid(b,"version"));
        effective=OffsetDateTime.parse(str(b,"effectiveAt"));
        if(db.sql("""
            select exists(select from ouf_udp.lot_control where tenant_id=:t and source_id=:s and source_seq=:n)
            """).param("t",e.tenant()).param("s",e.source()).param("n",seq).query(Boolean.class).single())
          return fault(e,true);
        revoke=true;
      }
      case "authority" -> {
        e.shape("sequence","version","producer","operation","scope","authorityVersion","decisionRef",
            "allowed","configRevision","effectiveAt","freshUntil","withdrawalHead");
        boolean applies=applies(e);
        number=e.number("sequence",1);
        revision=e.number("authorityVersion",1);
        head=e.number("withdrawalHead",0);
        version=UUID.fromString(uuid(b,"version"));
        long config=e.number("configRevision",1);
        str(b,"decisionRef");
        effective=OffsetDateTime.parse(str(b,"effectiveAt"));
        var expiry=OffsetDateTime.parse(str(b,"freshUntil"));
        check(b.get("allowed").isBoolean());
        boolean denied=!b.get("allowed").booleanValue();
        if(!denied && draining)throw forbidden();
        // Preserve an existing ACK above, but never mint a new one for a superseded grant.
        if(!denied && db.sql("""
            select exists(select from ouf_udp.lot_control where tenant_id=:t and source_id=:s and bundle_ref=:r
                and kind='withdrawal')
              or exists(select from ouf_udp.lot_v62 where tenant_id=:t and source_id=:s and bundle_ref=:r
                and producer=:p and applies=:applies and wire_body::jsonb->>'allowed'='false')
            """).param("t",e.tenant()).param("s",e.source()).param("r",e.ref()).param("p",e.producer())
            .param("applies",applies).query(Boolean.class).single())return null;
        var now=OffsetDateTime.now();
        if(!denied && (!expiry.isAfter(effective) || expiry.isAfter(effective.plusHours(24))))
          return applies?fault(e,false):null;
        boolean late=!denied && (effective.isAfter(now) || !expiry.isAfter(now));
        // For each producer and publication, applies identifies the validated recipient role.
        // The serialized scope (including whitespace) remains part of the immutable wire evidence.
        if(db.sql("""
            select exists(select from ouf_udp.lot_v62 where producer=:p and tenant_id=:t and source_id=:s
              and bundle_ref=:bundle and applies=:applies and ((authority_seq=:n and not :late) or version_id<>:uuid
                or (authority_seq<:n and (authority_version>=:v or withdrawal_head>:head))
                or (authority_seq>:n and (authority_version<=:v or withdrawal_head<:head))))
            """).param("p",e.producer()).param("t",e.tenant()).param("s",e.source())
            .param("late",late).param("bundle",e.ref()).param("applies",applies)
            .param("uuid",version).param("n",number).param("v",revision).param("head",head).query(Boolean.class).single())
          return applies?fault(e,false):null;
        if(late){
          // Expired: the authority has ended. Before its time: the previous decision lasts until its own expiry.
          // Not when the owner has already replaced it: the newer decision stands.
          if(applies && !expiry.isAfter(now))db.sql("""
              insert into ouf_udp.lot_authority_late(producer,tenant_id,source_id,bundle_ref)
              select :p,:t,:s,:r where not exists(select from ouf_udp.lot_authority_event where producer=:p
                and tenant_id=:t and source_id=:s and bundle_ref=:r and seq>=:n)
              on conflict(tenant_id,source_id,bundle_ref,producer) do update set seen_at=clock_timestamp()
              """).param("p",e.producer()).param("t",e.tenant()).param("s",e.source()).param("r",e.ref())
              .param("n",number).update();
          return NOT_CURRENT;
        }
        if(applies){
          int inserted=db.sql("""
              insert into ouf_udp.lot_authority_event(producer,event_id,tenant_id,source_id,bundle_ref,version,seq,
                effective_at,fresh_until,denied) values(:p,:id,:t,:s,:r,:v,:n,:at,:expiry,:deny)
              """).param("p",e.producer()).param("id",e.id()).param("t",e.tenant()).param("s",e.source())
              .param("r",e.ref()).param("v",config).param("n",number)
              .param("at",effective).param("expiry",expiry).param("deny",denied).update();
          if(inserted!=1)return fault(e,false);
        }
        db.sql("""
            insert into ouf_udp.lot_v62(producer,event_id,tenant_id,source_id,bundle_ref,scope,applies,version_id,
              authority_seq,authority_version,withdrawal_head,wire_body,body_hash,receipt_ref)
            values(:p,:id,:t,:s,:r,:scope,:apply,:uuid,:n,:v,:head,:wire,:h,:receipt)
            """).param("p",e.producer()).param("id",e.id()).param("t",e.tenant()).param("s",e.source())
            .param("r",e.ref()).param("scope",str(b,"scope")).param("apply",applies).param("uuid",version)
            .param("n",number).param("v",revision).param("head",head)
            .param("wire",new String(bytes,java.nio.charset.StandardCharsets.UTF_8))
            .param("h",e.digest()).param("receipt",receipt).update();
        if(!applies)return e.ack(receipt,false);
        revoke=denied;
      }
      case "install" -> {
        if(draining){
          if(b.path("asset").has("version"))throw new CsvComparison.Wait(5);
          throw forbidden();
        }
        String refusal=install(e,request,cap);
        if(refusal!=null)return Map.of("code",refusal);
      }
      case "decision" -> conclude(e);
      default -> throw invalid();
    }
    if(revoke){
      db.sql("""
          update ouf_udp.lot_profile set revoked=true where tenant_id=:t and source_id=:s and bundle_ref=:r and not revoked
          """).param("t",e.tenant()).param("s",e.source()).param("r",e.ref()).update();
    }
    boolean decision="decision".equals(e.kind());
    db.sql("""
        insert into ouf_udp.lot_control(producer,event_id,kind,tenant_id,source_id,bundle_ref,body_hash,
          source_seq,version_id,effective_at,authority_seq,authority_version,withdrawal_head,receipt_ref,decision_run,decision_ref)
        values(:p,:id,:k,:t,:s,:r,:h,:seq,:version,:at,:n,:rev,:head,:receipt,:run,:decision)
        """).param("p",e.producer()).param("id",e.id()).param("k",e.kind()).param("t",e.tenant())
        .param("s",e.source()).param("r",e.ref()).param("h",e.digest()).param("seq",seq)
        .param("version",version).param("at",effective).param("n",number).param("rev",revision)
        .param("head",head).param("receipt",receipt)
        .param("run",decision?UUID.fromString(uuid(b,"ingestionRunId")):null)
        .param("decision",decision?UUID.fromString(uuid(b,"decisionRef")):null).update();
    if("withdrawal".equals(e.kind()))new Visibility(db).withdraw(e.tenant(),e.source(),e.ref());
    return e.ack(receipt,false);
  }

  private boolean applies(Event e){
    var b=e.body();
    String scope=str(b,"scope");
    check(e.producer().equals(str(b,"producer")));
    if("ONBOARDING".equals(e.producer())){
      check("PUBLISH".equals(str(b,"operation")) && scope.equals("PUBLISH:"+e.ref()));
      return true;
    }
    var parts=read(scope);
    check("MAPPING_READ".equals(str(b,"operation")) && parts.isArray() && parts.size()==3
        && "MAPPING_READ".equals(parts.get(0).textValue()) && e.ref().equals(parts.get(1).textValue()));
    String role=parts.get(2).textValue();
    if("UDP".equals(role))return true;
    if("INGESTION_RUNTIME".equals(role))return false;
    throw forbidden();
  }

  private Map<String,Object> fault(Event e,boolean sourceWide){
    return fault(e,sourceWide,e.ref());
  }

  private Map<String,Object> fault(Event e,boolean sourceWide,String bundle){
    if(sourceWide)db.sql("insert into ouf_udp.lot_stream_fault(tenant_id,source_id) values(:t,:s) on conflict do nothing")
        .param("t",e.tenant()).param("s",e.source()).update();
    else db.sql("""
        insert into ouf_udp.lot_authority_fault(tenant_id,source_id,bundle_ref,cause) values(:t,:s,:r,'CONFLICT')
        on conflict(tenant_id,source_id,bundle_ref) do update set cause='CONFLICT'
        """)
        .param("t",e.tenant()).param("s",e.source()).param("r",bundle).update();
    return null; // commit the denial before returning 409
  }

  private UUID requireReady(String tenant,String source,String ref){
    return db.sql("""
        select attestation_ref from ouf_udp.lot_control_ready a
        where tenant_id=:t and source_id=:s and bundle_ref=:r
          and not exists(select from ouf_udp.lot_profile p where p.bundle_ref=a.bundle_ref and (p.revoked or not p.enabled))
          and not exists(select from ouf_udp.api_source_block b where b.tenant_id=a.tenant_id and b.source_id=a.source_id)
        """).param("t",tenant).param("s",source).param("r",ref).query(UUID.class)
        .optional().orElseThrow(()->new ResponseStatusException(HttpStatus.FORBIDDEN));
  }

  static ObjectNode installCandidate(JsonNode command){
    JsonNode original=command.path("candidate");
    check(original.isObject() && original.path("evidence").isObject());
    if("CSV".equals(original.at("/mapping/source/mode").asText())){
      exact(command,"eventId","tenant","sourceId","bundleRef","candidate","asset");
      check(command.get("asset").equals(original.get("asset")));
    }else exact(command,"eventId","tenant","sourceId","bundleRef","candidate");
    return original.deepCopy();
  }

  private static final class ExpiredCheck extends RuntimeException {}

  private String install(Event e,HttpServletRequest request,String capability){
    UUID id=requireReady(e.tenant(),e.source(),e.ref());
    ObjectNode candidate=installCandidate(e.body());
    var attestations=((ObjectNode)candidate.get("evidence")).remove("attestations");
    check(attestations!=null);
    var b=candidate.get("mapping");
    if(!CodelistV2.bundle(b))verifyCandidate(candidate,contract);
    var scope=b.get("scope");
    check(e.tenant().equals(str(scope,"tenant")) && e.source().equals(str(scope,"sourceId"))
        && e.ref().equals(str(scope,"bundleRef")));
    boolean periodic="SCHEMA".equals(b.at("/source/mode").asText()) && LotHead.isPeriodic(db,e.tenant(),e.source(),e.ref());
    var pair=receipts(b,attestations,periodic?null:OffsetDateTime.now());
    if(CodelistV2.bundle(b))verifyCandidate(candidate,contract);
    var udp=pair.get("UDP");
    check(id.toString().equals(uuid(udp,"attestationRef")));
    String digest=hash(candidate);
    check(("ingestion:"+digest.substring(7)).equals(str(pair.get("INGESTION_RUNTIME"),"attestationRef")));
    var asset=e.body().path("asset");
    var hashes=asset.get("rowHashes");
    if(asset.has("version")){
      var checked=read(db.sql("select (capabilities->'csvAsset')::text from ouf_udp.lot_attestation where attestation_ref=:id")
          .param("id",id).query(String.class).optional().orElseThrow(()->new CsvComparison.Refusal("CSV_DRIFT")));
      CsvComparison.require(checked.equals(asset),"CSV_DRIFT");
      var result=versions.bind(candidate,checked,digest,(op,start,page)->{
        authorize(request,capability,e.tenant(),e.source(),str(start,"practiceRef"));
        CsvComparison.require(e.tenant().equals(str(start,"tenant")) && e.source().equals(str(start,"sourceId")),"CSV_AUTHORITY");
        return CsvVersionApi.local(db,op,start,page,request);
      });
      if(result.has("code"))return str(result,"code");
      hashes=versions.list(checked,true);
    }
    // CHECK generations never overlap under the source lock. For periodic requests
    // compare both deadlines to the actual insert time, after matching the receipt.
    var insert=db.sql("""
        insert into ouf_udp.lot_install_request(attestation_ref,candidate_hash,mapping,attestations)
        select attestation_ref,candidate_hash,cast(:b as jsonb),cast(:a as jsonb)
        from ouf_udp.lot_attestation where attestation_ref=:id and candidate_hash=:hash
          and publication_hash=:pub%s
          and (expires_at=:until or exists(select from ouf_udp.lot_check_generation g
            where g.attestation_ref=:id and g.expires_at=:until)) on conflict do nothing
        """.formatted(periodic?"":" and :until>clock_timestamp()")
        +(periodic?"returning created_at>=:until or created_at>=:ingestion":""))
        .param("b",b.toString()).param("a",attestations.toString()).param("id",id)
        .param("hash",digest).param("pub",hash(candidate.get("publication"))).param("until",OffsetDateTime.parse(str(udp,"expiresAt")));
    if(periodic){
      boolean expired=insert.param("ingestion",OffsetDateTime.parse(str(pair.get("INGESTION_RUNTIME"),"expiresAt")))
          .query(Boolean.class).optional().orElseThrow(LotContract::invalid);
      if(expired)throw new ExpiredCheck(); // Roll back the request and its scheduled job together.
      LotModel.approve(db,id,b,candidate.get("publication"));
    }else check(insert.update()==1);
    if("CSV".equals(b.at("/source/mode").asText())){
      db.sql("""
          insert into ouf_udp.lot_asset(attestation_ref,file_hash,unit_hash,row_hashes)
          values(:id,:h,:unit,cast(:rows as jsonb))
          """).param("id",id).param("h",str(asset,"fileHash")).param("unit",hash(asset.get("unitProfileRef")))
          .param("rows",hashes.toString()).update();
    }
    return null;
  }

  private void conclude(Event e){
    requireReady(e.tenant(),e.source(),e.ref());
    e.shape("ingestionRunId","handoffId","decisionRef","occurrenceRef","itemSha256","disposition");
    var b=e.body();
    String disposition=str(b,"disposition"),run=uuid(b,"ingestionRunId");
    check(Set.of("TERMINAL_DISCARD","RETRY_AUTHORIZED","APPLIED").contains(disposition));
    String occurrence=str(b,"occurrenceRef");
    check(occurrence.matches("api-page:[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}/[0-9]{1,19}/[0-9]{1,4}")
        && str(b,"itemSha256").matches("[a-f0-9]{64}"));
    // An owner message can only link an existing, exactly bound HUMAN audit.
    check(db.sql("""
        insert into ouf_udp.lot_conclusion(decision_ref,candidate_id,handoff_id,occurrence_ref,item_sha256,disposition)
        select a.audit_id,d.candidate_id,d.handoff_id,:o,:sha,:disp
        from ouf_udp.lot_readable_delivery d join ouf_udp.governance_audit a on a.tenant_id=d.tenant_id
        join ouf_udp.lot_human_approval u on u.decision_ref=a.audit_id and u.handoff_id=d.handoff_id and u.occurrence_ref=:o
        join ouf_udp.lot_page_evidence p on p.candidate_id=d.candidate_id and p.handoff_id=u.handoff_id and p.occurrence_ref=u.occurrence_ref and p.item_sha256=:sha
        where d.tenant_id=:t and d.source_id=:s and d.handoff_id=:h
          and d.candidate_id=(select candidate_id from ouf_udp.lot_observation where handoff_id=:h) and d.payload->>'ingestionRunId'=:run
          and d.payload#>>'{contractRefs,bundleRef}'=:r and d.payload#>>'{apiObservation,itemSha256}'=:sha
          and a.audit_id=:decision and a.actor_type='HUMAN' and a.outcome='APPROVED' and a.capability=:cap
          and a.evidence_hash=:digest and a.action=:disp
          and ((:disp='APPLIED' and exists(select from ouf_udp.lot_result f where f.candidate_id=d.candidate_id and f.handoff_id=d.handoff_id
                 and f.outcome<>'CONFLICT')) or (:disp<>'APPLIED' and d.state='HELD'))
          and not exists(select from ouf_udp.lot_conclusion c where c.handoff_id=d.handoff_id and c.occurrence_ref=:o and c.disposition<>'RETRY_AUTHORIZED')
        on conflict do nothing
        """).param("o",occurrence).param("sha",str(b,"itemSha256")).param("disp",disposition)
        .param("t",e.tenant()).param("s",e.source()).param("h",str(b,"handoffId")).param("run",run)
        .param("r",e.ref()).param("decision",UUID.fromString(uuid(b,"decisionRef")))
        .param("cap",ApiQuarantineService.APPROVE).param("digest",unsigned(b,"eventId")).update()==1);
  }

  @ExceptionHandler(PublishedRuntimeConfiguration.MissingBitemporal.class)
  ResponseEntity<?> missingBitemporal(PublishedRuntimeConfiguration.MissingBitemporal failure){
    return ResponseEntity.unprocessableEntity().body(Map.of("code",failure.getMessage()));
  }

  @ExceptionHandler({IllegalArgumentException.class,java.time.DateTimeException.class,FrozenContractValidator.ContractViolation.class})
  ResponseEntity<?> invalidEvent(){return ResponseEntity.unprocessableEntity().build();}
}
