package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotHead {
  @Value("${ouf.udp.deferred-visibility.periodic-enabled:false}") boolean enabled;
  @Value("${ouf.udp.deferred-visibility.periodic-partition-key:}") String partitionKey="";

  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final RuntimeIntakeAuthorization auth;

  LotHead(JdbcClient db,TransactionTemplate tx,RuntimeIntakeAuthorization auth){
    this.db=db;
    this.tx=tx;
    this.auth=auth;
  }

  boolean enabled(){
    return enabled && !partitionKey.isBlank() && auth.periodicIdentityConfigured();
  }

  static boolean isPeriodic(JdbcClient db,String ref){
    return db.sql("""
        select exists(select from ouf_udp.lot_installation i join ouf_udp.lot_attestation a using(attestation_ref)
          where i.bundle_ref=:r and a.capabilities->'periodicApi'='true'::jsonb)
        """).param("r",ref).query(Boolean.class).single();
  }

  boolean hasHistory(JsonNode scope){
    return db.sql("""
        select exists(select from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref)
          where p.tenant_id=:t and p.source_id=:s and c.lot#>>'{scope,typeCode}'=:type)
          or exists(select from ouf_udp.api_handoff_outcome
            where tenant_id=:t and source_id=:s and type_code=:type)
          or exists(select from ouf_udp.api_source_object
            where tenant_id=:t and source_id=:s and type_code=:type)
        """).param("t",str(scope,"tenant")).param("s",str(scope,"sourceId"))
        .param("type",str(scope,"typeCode")).query(Boolean.class).single();
  }

  static boolean apiPull(JsonNode publication){
    return "EXTERNAL_API".equals(publication.at("/source/sourceKind").asText())
        && "PULL".equals(publication.at("/source/acquisitionMode").asText());
  }

  void recordProfile(ObjectNode capabilities,JsonNode mapping,JsonNode publication){
    if(!enabled || !apiPull(publication) || !"SCHEMA".equals(mapping.at("/source/mode").asText()))return;
    capabilities.put("periodicApi",true);
    String cadence=publication.at("/syncProfile/pollInterval").textValue();
    if(partitionKey.isBlank() || cadence==null || !"FULL_SNAPSHOT".equals(mapping.path("changeRepresentationProfile").asText()))return;
    try{
      if(Duration.parse(cadence).isPositive())capabilities.put("periodicPartitionKey",partitionKey);
    }catch(DateTimeParseException invalid){
      // An incomplete periodic profile grants no access.
    }
  }

  // Call with the source lock held. The same proof is used for installed, Q and publication.
  JsonNode installed(String tenant,String source,String ref,UUID attestation,String digest){
    if(!enabled() || !auth.periodicTenant(tenant))throw denied();
    return db.sql("""
        select p.bundle::text from ouf_udp.lot_authorized p
        join ouf_udp.lot_installation i using(bundle_ref)
        join ouf_udp.lot_attestation a using(attestation_ref)
        join ouf_udp.lot_install_job j using(attestation_ref)
        join ouf_udp.lot_install_request r using(attestation_ref)
        where p.tenant_id=:t and p.source_id=:s and p.bundle_ref=:r
          and j.state='INSTALLED' and j.reason is null
          and (cast(:id as uuid) is null or a.attestation_ref=:id)
          and (cast(:h as text) is null or a.candidate_hash=:h)
          and a.candidate_hash ~ '^sha256:[0-9a-f]{64}$' and r.candidate_hash=a.candidate_hash
          and r.mapping=p.bundle and i.ingestion_attestation='ingestion:'||substring(a.candidate_hash from 8)
          and p.outcome_contract='ouf.lot-outcome.v1' and p.bundle#>>'{source,mode}'='SCHEMA'
          and p.bundle#>>'{model,contract}'='ouf.row-model.v2'
          and p.bundle->>'changeRepresentationProfile'='FULL_SNAPSHOT'
          and a.capabilities->'periodicApi'='true'::jsonb
          and a.capabilities->'contracts'=cast(:contracts as jsonb)
          and a.capabilities->>'periodicPartitionKey'=:key
          and a.expires_at>clock_timestamp()
          and jsonb_array_length(r.attestations)=2
          and exists(select from jsonb_array_elements(r.attestations) x
              where x->>'consumer'='INGESTION_RUNTIME' and x->>'attestationRef'=i.ingestion_attestation
                and x->'compatible'='true'::jsonb and x->>'bundleHash'=a.bundle_hash
                and x->>'configurationHash'=a.configuration_hash and x->>'configRevision'=a.config_revision::text
                and (x->>'expiresAt')::timestamptz>clock_timestamp())
          and exists(select from jsonb_array_elements(r.attestations) x
              where x->>'consumer'='UDP' and x->>'attestationRef'=a.attestation_ref::text
                and x->'compatible'='true'::jsonb and x->>'bundleHash'=a.bundle_hash
                and x->>'configurationHash'=a.configuration_hash and x->>'configRevision'=a.config_revision::text
                and (x->>'expiresAt')::timestamptz=a.expires_at)
          and not exists(select from ouf_udp.lot_v62 v where not v.applies and v.producer='AUTHORIZATION'
            and v.tenant_id=p.tenant_id and v.source_id=p.source_id and v.bundle_ref=p.bundle_ref
            and v.wire_body::jsonb->>'allowed'='false')
        """).param("t",tenant).param("s",source).param("r",ref).param("key",partitionKey)
        .param("contracts",JSON.valueToTree(LotCompatibility.CONTRACTS).toString())
        .param("id",attestation,java.sql.Types.OTHER).param("h",digest,java.sql.Types.VARCHAR)
        .query(String.class).optional().map(LotContract::read).orElseThrow(LotHead::denied);
  }

  ObjectNode readHead(JsonNode query){
    var scope=query.get("scope");
    String tenant=str(scope,"tenant"),source=str(scope,"sourceId"),ref=str(scope,"bundleRef");
    if(!partitionKey.equals(str(query,"partitionKey")))throw denied();
    String partition=LotIntake.Scope.partition(query);
    return tx.execute(status->{
      // Also fences the absent partition against first intake. The partition row lock
      // fences the present pointer against promotion, even across bundle versions.
      ApiQuarantineService.lockSource(db,tenant,source);
      var pinned=installed(tenant,source,ref,null,null);
      if(!scope.equals(pinned.get("scope")))throw denied();
      var pointer=db.sql("select seq,visible_hash,denied from ouf_udp.lot_partition where id=:p for update")
          .param("p",partition).query().listOfRows();
      ObjectNode proof=query.deepCopy();
      if(pointer.isEmpty()){
        // A differently keyed native lot for this vertical is evidence against a fresh origin.
        if(hasHistory(scope))throw denied();
        return proof.put("sequenceNo",0).putNull("lotId").putNull("ingestionRunId")
            .putNull("outcomeHash").putNull("visibleHash");
      }
      if(pointer.size()!=1)throw denied();
      var state=pointer.getFirst();
      long sequence=(Long)state.get("seq");
      String visible=(String)state.get("visible_hash");
      if(Boolean.TRUE.equals(state.get("denied")))throw denied();
      if(sequence==0 && visible==null){
        boolean pending=db.sql("""
            select exists(select from ouf_udp.lot_candidate where partition_id=:p and state in ('READY','WAITING'))
              and not exists(select from ouf_udp.lot_generation where partition_id=:p)
            """).param("p",partition).query(Boolean.class).single();
        if(pending)throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
        throw denied();
      }
      if(sequence<=0 || visible==null)throw denied();
      var current=db.sql("""
          select c.id,c.bundle_ref,c.lot::text,c.outcome::text from ouf_udp.lot_current g
          join ouf_udp.lot_candidate c on c.id=g.candidate_id and c.partition_id=g.partition_id
          where g.partition_id=:p and g.tenant_id=:t and g.source_id=:s and g.seq=:n and g.visible_hash=:h
            and c.state='PROMOTED' and c.receipt is not null and c.refused_hash is null
          """).param("p",partition).param("t",tenant).param("s",source).param("n",sequence).param("h",visible)
          .query().listOfRows();
      if(current.size()!=1)throw denied();
      var row=current.getFirst();
      String currentRef=(String)row.get("bundle_ref");
      var currentPin=ref.equals(currentRef)?pinned:installed(tenant,source,currentRef,null,null);
      try{
        var lot=LotContract.read((String)row.get("lot"));
        var outcome=LotContract.read((String)row.get("outcome"));
        var key=LotIntake.Scope.of(lot);
        check(currentPin.get("scope").equals(lot.get("scope")) && currentPin.get("bundleHash").equals(lot.get("bundleHash"))
            && currentPin.at("/model/revision").equals(lot.get("revision"))
            && partition.equals(key.partition()) && row.get("id").equals(key.id())
            && Objects.equals(currentRef,key.ref()) && lot.path("sequenceNo").isIntegralNumber()
            && sequence==lot.path("sequenceNo").longValue() && lot.equals(outcome.get("lot"))
            && "ouf.lot-outcome.v1".equals(outcome.path("contract").asText()) && "COMPLETE".equals(outcome.path("status").asText())
            && outcome.path("blocks").isArray() && outcome.path("blocks").isEmpty());
        String digest=str(outcome,"outcomeHash");
        String id=LotCompatibility.uuid(lot,"lotId"),run=LotCompatibility.uuid(lot,"ingestionRunId");
        check(!id.equals(run) && digest.equals(unsigned(outcome,"outcomeHash")) && visible.equals(hash(List.of("visible",digest))));
        return proof.put("sequenceNo",sequence).put("lotId",id).put("ingestionRunId",run)
            .put("outcomeHash",digest).put("visibleHash",visible);
      }catch(IllegalArgumentException inconsistent){
        throw denied();
      }
    });
  }

  static ResponseStatusException denied(){return new ResponseStatusException(HttpStatus.FORBIDDEN);}
}
