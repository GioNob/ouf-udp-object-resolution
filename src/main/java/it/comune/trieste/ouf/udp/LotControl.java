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
final class LotControl implements org.springframework.beans.factory.SmartInitializingSingleton {
  static final String PATH="/api/internal/v1/udp/lot-control/{producer}/{kind}";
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
    db.sql("select attestation_ref from ouf_udp.lot_control_ready limit 0").query(UUID.class).list();
  }

  static String admit(RuntimeIntakeAuthorization auth,HttpServletRequest request,String producer,String kind){
    boolean allowed=switch(kind){
      case "withdrawal","install" -> "ONBOARDING".equals(producer);
      case "decision" -> "AUTHORIZATION".equals(producer);
      case "authority" -> Set.of("ONBOARDING","AUTHORIZATION").contains(producer);
      default -> false;
    };
    if(!allowed)throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    String capability="ouf.udp.lot."+producer.toLowerCase(Locale.ROOT)+"."+kind;
    auth.admitOwner(request,producer,capability);
    return capability;
  }

  @PostMapping(path=PATH,consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> receive(@PathVariable("producer") String producer,@PathVariable("kind") String kind,
                            @RequestBody byte[] bytes,HttpServletRequest request){
    String cap=admit(auth,request,producer,kind);
    var body=decode(bytes);
    String source=str(body,"sourceId"),ref=str(body,"bundleRef");
    String tenant=auth.require(request,cap,source,"decision".equals(kind)?str(body,"ingestionRunId"):null);
    if(!tenant.equals(str(body,"tenant")))throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    String event=uuid(body,"eventId");
    check(request.getQueryString()==null && Collections.list(request.getHeaders("Idempotency-Key")).equals(List.of(event)));
    var incoming=new Event(producer,kind,UUID.fromString(event),tenant,source,ref,hash(body),body);
    var ack=tx.execute(status->apply(incoming));
    if(ack==null)return ResponseEntity.status(409).build();
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(ack);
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

  private Map<String,Object> apply(Event e){
    db.sql("select pg_advisory_xact_lock(hashtextextended(:k,0))")
        .param("k","lot-control:"+e.producer()+":"+e.id()).query().singleRow();
    ApiQuarantineService.lockSource(db,e.tenant(),e.source());
    var previous=db.sql("""
        select kind,body_hash,receipt_ref from ouf_udp.lot_control where producer=:p and event_id=:id
        """).param("p",e.producer()).param("id",e.id()).query().listOfRows();
    if(!previous.isEmpty()){
      var row=previous.getFirst();
      if(!e.kind().equals(row.get("kind")) || !e.digest().equals(row.get("body_hash")))
        return fault(e,"withdrawal".equals(row.get("kind")) || "withdrawal".equals(e.kind()));
      if(Set.of("install","decision").contains(e.kind()))ready(e);
      if("decision".equals(e.kind()) && !db.sql("""
          select exists(select from ouf_udp.lot_readable_delivery d join ouf_udp.lot_conclusion c using(handoff_id)
            where c.decision_ref=:id and d.tenant_id=:t and d.source_id=:s and d.payload#>>'{contractRefs,bundleRef}'=:r)
          """).param("id",UUID.fromString(uuid(e.body(),"decisionRef"))).param("t",e.tenant())
          .param("s",e.source()).param("r",e.ref()).query(Boolean.class).single())
        throw new ResponseStatusException(HttpStatus.FORBIDDEN);
      return e.ack((UUID)row.get("receipt_ref"),true);
    }
    var b=e.body();
    OffsetDateTime effective=null;
    UUID version=null;
    Long seq=null,number=null,revision=null,head=null;
    switch(e.kind()){
      case "withdrawal" -> {
        e.shape("sourceSequence","versionId","effectiveAt");
        seq=e.number("sourceSequence",1);
        version=UUID.fromString(uuid(b,"versionId"));
        effective=OffsetDateTime.parse(str(b,"effectiveAt"));
        if(db.sql("""
            select exists(select from ouf_udp.lot_control where tenant_id=:t and source_id=:s and source_seq=:n)
            """).param("t",e.tenant()).param("s",e.source()).param("n",seq).query(Boolean.class).single())
          return fault(e,true);
      }
      case "authority" -> {
        e.shape("sequence","version","configRevision","effectiveAt","freshUntil","denied","withdrawalHead");
        number=e.number("sequence",1);
        revision=e.number("version",1);
        head=e.number("withdrawalHead",0);
        effective=OffsetDateTime.parse(str(b,"effectiveAt"));
        var expiry=OffsetDateTime.parse(str(b,"freshUntil"));
        check(b.get("denied").isBoolean());
        boolean denied=b.get("denied").booleanValue();
        if(!denied && (!expiry.isAfter(effective) || expiry.isAfter(effective.plusHours(24))
            || effective.isAfter(OffsetDateTime.now()) || !expiry.isAfter(OffsetDateTime.now())))return fault(e,false);
        if(db.sql("""
            select exists(select from ouf_udp.lot_control where kind='authority' and producer=:p
              and tenant_id=:t and source_id=:s and bundle_ref=:r and
              (authority_seq=:n or (authority_seq<:n and (authority_version>=:v or withdrawal_head>:head))
                or (authority_seq>:n and (authority_version<=:v or withdrawal_head<:head))))
            """).param("p",e.producer()).param("t",e.tenant()).param("s",e.source()).param("r",e.ref())
            .param("n",number).param("v",revision).param("head",head).query(Boolean.class).single())return fault(e,false);
        int inserted=db.sql("""
            insert into ouf_udp.lot_authority_event(producer,event_id,tenant_id,source_id,bundle_ref,version,seq,
              effective_at,fresh_until,denied) values(:p,:id,:t,:s,:r,:v,:n,:at,:expiry,:deny)
            """).param("p",e.producer()).param("id",e.id()).param("t",e.tenant()).param("s",e.source())
            .param("r",e.ref()).param("v",e.number("configRevision",1)).param("n",number)
            .param("at",effective).param("expiry",expiry).param("deny",denied).update();
        if(inserted!=1)return fault(e,false);
      }
      case "install" -> install(e);
      case "decision" -> conclude(e);
      default -> throw invalid();
    }
    if(e.kind().equals("withdrawal") || e.kind().equals("authority") && b.get("denied").booleanValue()){
      db.sql("""
          update ouf_udp.lot_profile set revoked=true where tenant_id=:t and source_id=:s and bundle_ref=:r and not revoked
          """).param("t",e.tenant()).param("s",e.source()).param("r",e.ref()).update();
    }
    UUID receipt=db.sql("""
        insert into ouf_udp.lot_control(producer,event_id,kind,tenant_id,source_id,bundle_ref,body_hash,
          source_seq,version_id,effective_at,authority_seq,authority_version,withdrawal_head)
        values(:p,:id,:k,:t,:s,:r,:h,:seq,:version,:at,:n,:rev,:head) returning receipt_ref
        """).param("p",e.producer()).param("id",e.id()).param("k",e.kind()).param("t",e.tenant())
        .param("s",e.source()).param("r",e.ref()).param("h",e.digest()).param("seq",seq)
        .param("version",version).param("at",effective).param("n",number).param("rev",revision)
        .param("head",head).query(UUID.class).single();
    return e.ack(receipt,false);
  }

  private Map<String,Object> fault(Event e,boolean sourceWide){
    if(sourceWide)db.sql("insert into ouf_udp.lot_stream_fault(tenant_id,source_id) values(:t,:s) on conflict do nothing")
        .param("t",e.tenant()).param("s",e.source()).update();
    else db.sql("insert into ouf_udp.lot_authority_fault(tenant_id,source_id,bundle_ref) values(:t,:s,:r) on conflict do nothing")
        .param("t",e.tenant()).param("s",e.source()).param("r",e.ref()).update();
    return null; // commit the denial before returning 409
  }

  private UUID ready(Event e){
    return db.sql("""
        select attestation_ref from ouf_udp.lot_control_ready a
        where tenant_id=:t and source_id=:s and bundle_ref=:r
          and not exists(select from ouf_udp.lot_profile p where p.bundle_ref=a.bundle_ref and (p.revoked or not p.enabled))
          and not exists(select from ouf_udp.api_source_block b where b.tenant_id=a.tenant_id and b.source_id=a.source_id)
        """).param("t",e.tenant()).param("s",e.source()).param("r",e.ref()).query(UUID.class)
        .optional().orElseThrow(()->new ResponseStatusException(HttpStatus.FORBIDDEN));
  }

  private void install(Event e){
    UUID id=ready(e);
    JsonNode original=e.body().path("candidate");
    check(original.isObject() && original.path("evidence").isObject());
    ObjectNode candidate=original.deepCopy();
    var attestations=((ObjectNode)candidate.get("evidence")).remove("attestations");
    check(attestations!=null);
    verifyCandidate(candidate,contract);
    var b=candidate.get("mapping");
    var pair=receipts(b,attestations,OffsetDateTime.now());
    var udp=pair.get("UDP");
    check(id.toString().equals(uuid(udp,"attestationRef")));
    String digest=hash(candidate);
    check(db.sql("""
        insert into ouf_udp.lot_install_request(attestation_ref,candidate_hash,mapping,attestations)
        select attestation_ref,candidate_hash,cast(:b as jsonb),cast(:a as jsonb)
        from ouf_udp.lot_attestation where attestation_ref=:id and candidate_hash=:hash
          and expires_at=:until and expires_at>clock_timestamp() on conflict do nothing
        """).param("b",b.toString()).param("a",attestations.toString()).param("id",id)
        .param("hash",digest).param("until",OffsetDateTime.parse(str(udp,"expiresAt"))).update()==1);
    if("CSV".equals(b.at("/source/mode").asText())){
      e.shape("candidate","asset");
      var asset=e.body().get("asset");
      LotOccurrence.verifyAsset(candidate,asset);
      db.sql("""
          insert into ouf_udp.lot_asset(attestation_ref,file_hash,unit_hash,row_hashes)
          values(:id,:h,:unit,cast(:rows as jsonb))
          """).param("id",id).param("h",str(asset,"fileHash")).param("unit",hash(asset.get("unitProfileRef")))
          .param("rows",asset.get("rowHashes").toString()).update();
    }else e.shape("candidate");
  }

  private void conclude(Event e){
    ready(e);
    e.shape("ingestionRunId","handoffId","decisionRef","occurrenceRef","itemSha256","disposition");
    var b=e.body();
    String disposition=str(b,"disposition"),run=uuid(b,"ingestionRunId");
    check(Set.of("TERMINAL_DISCARD","RETRY_AUTHORIZED","APPLIED").contains(disposition));
    String occurrence=str(b,"occurrenceRef");
    check(occurrence.matches("api-page:[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}/[0-9]{1,19}/[0-9]{1,4}")
        && str(b,"itemSha256").matches("[a-f0-9]{64}"));
    // An owner message can only link an existing, exactly bound HUMAN audit.
    check(db.sql("""
        insert into ouf_udp.lot_conclusion(decision_ref,handoff_id,occurrence_ref,item_sha256,disposition)
        select a.audit_id,d.handoff_id,:o,:sha,:disp
        from ouf_udp.lot_readable_delivery d join ouf_udp.governance_audit a on a.tenant_id=d.tenant_id
        where d.tenant_id=:t and d.source_id=:s and d.handoff_id=:h and d.payload->>'ingestionRunId'=:run
          and d.payload#>>'{contractRefs,bundleRef}'=:r and d.payload#>>'{apiObservation,itemSha256}'=:sha
          and a.audit_id=:decision and a.actor_type='HUMAN' and a.outcome='APPROVED' and a.capability=:cap
          and a.evidence_hash=:digest and a.action=:disp
          and ((:disp='APPLIED' and exists(select from ouf_udp.lot_final f where f.handoff_id=d.handoff_id
                 and f.outcome<>'CONFLICT')) or (:disp<>'APPLIED' and d.state='HELD'))
          and not exists(select from ouf_udp.lot_conclusion c where c.occurrence_ref=:o and c.disposition<>'RETRY_AUTHORIZED')
        on conflict do nothing
        """).param("o",occurrence).param("sha",str(b,"itemSha256")).param("disp",disposition)
        .param("t",e.tenant()).param("s",e.source()).param("h",str(b,"handoffId")).param("run",run)
        .param("r",e.ref()).param("decision",UUID.fromString(uuid(b,"decisionRef")))
        .param("cap",ApiQuarantineService.APPROVE).param("digest",unsigned(b,"eventId")).update()==1);
  }

  @ExceptionHandler({IllegalArgumentException.class,java.time.DateTimeException.class,FrozenContractValidator.ContractViolation.class})
  ResponseEntity<?> invalidEvent(){return ResponseEntity.unprocessableEntity().build();}
}
