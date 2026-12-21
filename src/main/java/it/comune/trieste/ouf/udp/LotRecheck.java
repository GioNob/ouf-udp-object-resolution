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
    try{answer=decode(owner.ownerRead("lot-candidates",request));}
    catch(IllegalArgumentException malformed){throw PublicationAccessFailure.invalid();}
    if(!request.equals(answer.path("request")))throw PublicationAccessFailure.invalid();
    String state=answer.path("state").asText();
    if(Set.of("VETO","REVOKED","SUPERSEDED","CONTENT_CHANGED","CONSENT_EXPIRED","CONFLICT").contains(state))
      throw new IllegalArgumentException("UDP_LOT_"+state);
    var expiry=answer.path("consentUntil");
    if(!"APPROVED".equals(state) || !(expiry.isNull() || expiry.isIntegralNumber() && expiry.canConvertToLong())
        || !answer.path("validUntil").isIntegralNumber() || !answer.path("validUntil").canConvertToLong())
      throw PublicationAccessFailure.invalid();
    long end=answer.get("validUntil").longValue();
    if(end>System.currentTimeMillis()+30000)throw PublicationAccessFailure.invalid();
    UUID proof;
    try{proof=UUID.fromString(answer.path("proofRef").asText());}
    catch(IllegalArgumentException invalid){throw PublicationAccessFailure.invalid();}
    if(proof.equals(ref))throw PublicationAccessFailure.invalid();
    var result=new LotRecheck(ref,effect,proof,Instant.ofEpochMilli(end).atOffset(ZoneOffset.UTC),
        expiry.isNull()?null:expiry.longValue());
    result.verify();
    return result;
  }

  void verify(){
    if(consent!=null && consent<=System.currentTimeMillis())throw new IllegalArgumentException("UDP_LOT_CONSENT_EXPIRED");
    if(!until.isAfter(OffsetDateTime.now()))throw PublicationAccessFailure.network();
  }

  void recordEffect(JdbcClient db){
    verify();
    RuntimeIntakeAuthorization.beforeCommit(this::verify);
    db.sql("""
        insert into ouf_udp.lot_recheck(attestation_ref,effect,proof_ref,valid_until,consent_until)
        values(:r,:e,:p,:u,:c)
        """).param("r",ref).param("e",effect).param("p",proof).param("u",until)
        .param("c",consent,java.sql.Types.BIGINT).update();
  }
}
