package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.*;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/** D-166. Read-only owner resolution. APPROVED certifies the original THS decision
 * and a fresh Ingestion check for this exact effect. Never refresh a stored receipt. */
record LotRecheck(UUID ref,String effect,UUID proof,OffsetDateTime until,Long consent){
  static LotRecheck resolve(JdbcClient db,PublishedRuntimeConfiguration owner,JsonNode b,
                            String effect,String publicationHash){
    var pin=db.sql("""
        select a.attestation_ref,a.candidate_hash,a.publication_hash,a.bundle_hash
        from ouf_udp.lot_attestation a join ouf_udp.lot_control_ready ok using(attestation_ref)
        where a.bundle_ref=:r and a.tenant_id=:t and a.source_id=:s
        """).param("r",str(b.get("scope"),"bundleRef")).param("t",str(b.get("scope"),"tenant"))
        .param("s",str(b.get("scope"),"sourceId")).query().listOfRows().stream().findFirst().orElseThrow(LotHead::denied);
    var ref=(UUID)pin.get("attestation_ref");
    if(!publicationHash.equals(pin.get("publication_hash")) || !str(b,"bundleHash").equals(pin.get("bundle_hash")))
      throw new IllegalArgumentException("UDP_LOT_CONTENT_CHANGED");
    var request=JSON.createObjectNode().put("contract","ouf.lot-recheck.v1").put("effect",effect)
        .put("attestationRef",ref.toString()).put("candidateHash",(String)pin.get("candidate_hash"))
        .put("publicationHash",publicationHash);
    for(String key:List.of("scope","onboardingVersionId","configurationHash","configRevision","bundleHash"))
      request.set(key,b.get(key));
    JsonNode answer;
    long asked=System.currentTimeMillis();
    try{answer=decode(owner.ownerRead("lot-candidates",request));}
    catch(IllegalArgumentException malformed){throw PublicationAccessFailure.invalid();}
    if(!request.equals(answer.path("request")))throw PublicationAccessFailure.invalid();
    String state=answer.path("state").asText();
    if(Set.of("VETO","REVOKED","SUPERSEDED","CONTENT_CHANGED","CONSENT_EXPIRED","CONFLICT").contains(state))
      throw new IllegalArgumentException("UDP_LOT_"+state);
    var expiry=answer.path("consentExpiresAt");
    if(!"APPROVED".equals(state) || answer.size()!=5 || !(expiry.isNull() || expiry.isTextual())
        || !answer.path("validUntil").isIntegralNumber() || !answer.path("validUntil").canConvertToLong())
      throw PublicationAccessFailure.invalid();
    long end=PublishedRuntimeConfiguration.ownerValidity(answer.get("validUntil").longValue(),asked,System.currentTimeMillis(),
        owner.ownerClockToleranceMs);
    UUID proof;
    Long limit=null;
    try{
      proof=UUID.fromString(answer.path("proofRef").asText());
      if(!expiry.isNull()){
        var date=OffsetDateTime.parse(expiry.textValue());
        if(!ZoneOffset.UTC.equals(date.getOffset()))throw PublicationAccessFailure.invalid();
        limit=date.toInstant().toEpochMilli();
      }
    }catch(IllegalArgumentException | DateTimeException | ArithmeticException invalid){
      throw PublicationAccessFailure.invalid();
    }
    if(proof.equals(ref) || !proof.toString().equalsIgnoreCase(answer.path("proofRef").asText()))
      throw PublicationAccessFailure.invalid();
    // Outside the effect transaction. PostgreSQL least ignores NULL (no own deadline).
    var saved=db.sql("""
        insert into ouf_udp.lot_consent_limit as l(attestation_ref,consent_until) values(:r,:c)
        on conflict(attestation_ref) do update set consent_until=least(l.consent_until,excluded.consent_until)
        returning consent_until
        """).param("r",ref).param("c",limit,java.sql.Types.BIGINT).query().singleRow();
    var result=new LotRecheck(ref,effect,proof,Instant.ofEpochMilli(end).atOffset(ZoneOffset.UTC),
        (Long)saved.get("consent_until"));
    result.verify();
    return result;
  }

  void verify(){
    if(consent!=null && consent<=System.currentTimeMillis())throw new IllegalArgumentException("UDP_LOT_CONSENT_EXPIRED");
    if(!until.isAfter(OffsetDateTime.now()))throw PublicationAccessFailure.network();
  }

  void recordEffect(JdbcClient db){
    verify();
    var current=db.sql("""
        select consent_until from ouf_udp.lot_consent_limit where attestation_ref=:r for update
        """).param("r",ref).query().singleRow();
    if(!Objects.equals(consent,current.get("consent_until")))throw PublicationAccessFailure.network();
    RuntimeIntakeAuthorization.beforeCommit(()->{
      if(!db.sql("select exists(select from ouf_udp.lot_control_ready where attestation_ref=:r)")
          .param("r",ref).query(Boolean.class).single())throw LotHead.denied();
      verify();
    });
    db.sql("""
        insert into ouf_udp.lot_recheck(attestation_ref,effect,proof_ref,valid_until,consent_until)
        values(:r,:e,:p,:u,:c)
        """).param("r",ref).param("e",effect).param("p",proof).param("u",until)
        .param("c",consent,java.sql.Types.BIGINT).update();
  }
}
