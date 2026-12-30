package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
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

  // CHECK records the profile before INSTALL creates the installation row.
  static boolean isPeriodic(JdbcClient db,String tenant,String source,String ref){
    return periodicPartition(db,tenant,source,ref).isPresent();
  }

  // An incomplete periodic CHECK must stay distinguishable from a native profile.
  static Optional<String> periodicPartition(JdbcClient db,String tenant,String source,String ref){
    return db.sql("""
        select coalesce(a.capabilities->>'periodicPartitionKey','') from ouf_udp.lot_attestation a
        where a.tenant_id=:t and a.source_id=:s and a.bundle_ref=:r and a.capabilities->'periodicApi'='true'::jsonb
        """).param("t",tenant).param("s",source).param("r",ref).query(String.class).optional();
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

  // The immutable install request distinguishes CSV even before the worker commits.
  static boolean isCsv(JdbcClient db,String tenant,String source,String ref){
    return db.sql("""
        select exists(select from ouf_udp.lot_attestation a
          join ouf_udp.lot_install_request r using(attestation_ref)
          where a.tenant_id=:t and a.source_id=:s and a.bundle_ref=:r and r.mapping#>>'{source,mode}'='CSV')
        """).param("t",tenant).param("s",source).param("r",ref).query(Boolean.class).single();
  }

  // Call with the source lock held. Neither lookup claims or advances a job.
  JsonNode installed(String tenant,String source,String ref,UUID attestation,String digest){
    if(!enabled() || !auth.periodicTenant(tenant))throw denied();
    return proof(tenant,source,ref,attestation,digest,false,null,false);
  }

  JsonNode csvInstalled(String tenant,String source,String ref,UUID attestation,String digest){
    if(!auth.periodicTenant(tenant))throw denied();
    if(attestation==null && digest==null){
      var mapping=stillInstalled(tenant,source,ref);
      if(mapping!=null)return mapping;
    }
    return proof(tenant,source,ref,attestation,digest,true,null,false);
  }

  private final LotRowCache installations=new LotRowCache();
  // The rows on which the constant part of the proof below depends: attestation, request, file, profile, installation.
  private static final String VERSION="""
      (select concat_ws(' ',a.xmin,a.ctid,r.xmin,r.ctid,x.xmin,x.ctid,p.xmin,p.ctid,i.xmin,i.ctid)
        from ouf_udp.lot_asset x,ouf_udp.lot_profile p,ouf_udp.lot_installation i
        where x.attestation_ref=a.attestation_ref and p.bundle_ref=a.bundle_ref and i.bundle_ref=a.bundle_ref)
      """;

  /**
   * The mapping of an installation already proven by {@link #proof}, when its rows are still those and everything that can
   * change is still in favour: the state of the installation, the times, the vetoes, the authority. Null for anything else,
   * and then the whole proof decides: this one alone never refuses.
   */
  private JsonNode stillInstalled(String tenant,String source,String ref){
    var known=installations.get(List.of(tenant,source,ref));
    if(known==null)return null;
    return db.sql("""
        select exists(select from ouf_udp.lot_attestation a
          join ouf_udp.lot_install_job j using(attestation_ref)
          join ouf_udp.lot_install_request r using(attestation_ref)
          where a.tenant_id=:t and a.source_id=:s and a.bundle_ref=:r and j.state='INSTALLED' and j.reason is null
            and a.expires_at>clock_timestamp()
            and not exists(select from jsonb_array_elements(r.attestations) x
              where (x->>'expiresAt')::timestamptz<=clock_timestamp())
            and not exists(select from ouf_udp.lot_v62 v where not v.applies and v.producer='AUTHORIZATION'
              and v.tenant_id=a.tenant_id and v.source_id=a.source_id and v.bundle_ref=a.bundle_ref
              and v.wire_body::jsonb->>'allowed'='false')
            and exists(select from ouf_udp.lot_authorized p where p.tenant_id=:t and p.source_id=:s and p.bundle_ref=:r)
            and\s"""+VERSION+"=:known)").param("t",tenant).param("s",source).param("r",ref).param("known",known.version())
        .query(Boolean.class).single()?known.document():null;
  }

  // Only for the promoted, pointer-selected base of a different CSV bundle.
  JsonNode csvPredecessor(String tenant,String source,String ref){
    if(!auth.periodicTenant(tenant))throw denied();
    return proof(tenant,source,ref,null,null,true,null,true);
  }

  private JsonNode proof(String tenant,String source,String ref,UUID attestation,String digest,boolean csv,
                         JsonNode headScope,boolean historical){
    // The immutable pair proves the original INSTALL. Only a CHECK on that same
    // attestation can renew technical validity. Evaluate expiry after all vetoes.
    String expiry=csv?"":"""
        coalesce((select max(g.expires_at) from ouf_udp.lot_check_generation g
          where g.attestation_ref=a.attestation_ref),a.expires_at)<=clock_timestamp() as expired,
        """;
    // READY proves only that INSTALL was accepted. Its worker rechecks expired receipts before any effect.
    String csvTime="case when :historical then prior.installed_at when j.state='READY' then r.created_at else clock_timestamp() end";
    String validity=csv?"a.expires_at>"+csvTime:"""
        not exists(select from ouf_udp.lot_consent_limit l
          where l.attestation_ref=a.attestation_ref and l.consent_until<=extract(epoch from clock_timestamp())*1000)
        """;
    String udpReceipt=csv?"(x->>'expiresAt')::timestamptz=a.expires_at":"""
        (x->>'expiresAt')::timestamptz>r.created_at
        and ((x->>'expiresAt')::timestamptz=a.expires_at or exists(
          select from ouf_udp.lot_check_generation g where g.attestation_ref=a.attestation_ref
            and g.expires_at=(x->>'expiresAt')::timestamptz))
        """;
    var jobs=db.sql("""
        select j.state,j.reason,r.mapping::text as mapping,\s"""+expiry+VERSION+"""
          as version from ouf_udp.lot_attestation a
        join ouf_udp.lot_install_job j using(attestation_ref)
        join ouf_udp.lot_install_request r using(attestation_ref)
        left join ouf_udp.lot_installation prior on prior.attestation_ref=a.attestation_ref and prior.bundle_ref=a.bundle_ref
        where a.tenant_id=:t and a.source_id=:s and a.bundle_ref=:r
          and (cast(:id as uuid) is null or a.attestation_ref=:id)
          and (cast(:h as text) is null or a.candidate_hash=:h)
          and a.candidate_hash ~ '^sha256:[0-9a-f]{64}$' and r.candidate_hash=a.candidate_hash
          and r.mapping#>>'{scope,tenant}'=:t and r.mapping#>>'{scope,sourceId}'=:s
          and r.mapping#>>'{scope,bundleRef}'=:r and r.mapping->>'bundleHash'=a.bundle_hash
          and r.mapping->>'configurationHash'=a.configuration_hash and r.mapping->>'configRevision'=a.config_revision::text
          and r.mapping#>>'{model,contract}'='ouf.row-model.v2'
          and r.mapping->>'changeRepresentationProfile'='FULL_SNAPSHOT'
          and a.capabilities->'contracts'=cast(:contracts as jsonb)
          and ((not :csv and r.mapping#>>'{source,mode}'='SCHEMA'
                and a.capabilities->'periodicApi'='true'::jsonb and a.capabilities->>'periodicPartitionKey'=:key)
            or (:csv and r.mapping#>>'{source,mode}'='CSV'
                and a.capabilities->'periodicApi' is null
                and r.mapping->>'onboardingVersionId'=a.capabilities->>'onboardingVersionId'
                and jsonb_array_length(a.capabilities->'rowGroups')::text=a.capabilities->>'rowCount'
                and jsonb_typeof(a.capabilities->'csvColumns')='object'
                and exists(select from ouf_udp.lot_asset x where x.attestation_ref=a.attestation_ref
                  and x.file_hash=a.capabilities->>'fileHash' and x.unit_hash=a.capabilities->>'unitHash'
                  and jsonb_array_length(x.row_hashes)::text=a.capabilities->>'rowCount')))
          and %s
          and jsonb_array_length(r.attestations)=2
          and exists(select from jsonb_array_elements(r.attestations) x
              where x->>'consumer'='INGESTION_RUNTIME' and x->>'attestationRef'='ingestion:'||substring(a.candidate_hash from 8)
                and x->'compatible'='true'::jsonb and x->>'bundleHash'=a.bundle_hash
                and x->>'configurationHash'=a.configuration_hash and x->>'configRevision'=a.config_revision::text
                and (x->>'expiresAt')::timestamptz>%s)
          and exists(select from jsonb_array_elements(r.attestations) x
              where x->>'consumer'='UDP' and x->>'attestationRef'=a.attestation_ref::text
                and x->'compatible'='true'::jsonb and x->>'bundleHash'=a.bundle_hash
                and x->>'configurationHash'=a.configuration_hash and x->>'configRevision'=a.config_revision::text
                and %s)
          and not exists(select from ouf_udp.lot_v62 v where not v.applies and v.producer='AUTHORIZATION'
            and v.tenant_id=a.tenant_id and v.source_id=a.source_id and v.bundle_ref=a.bundle_ref
            and v.wire_body::jsonb->>'allowed'='false')
          and (
            (j.state='INSTALLED' and j.reason is null and exists(
              select from ouf_udp.lot_authorized p join ouf_udp.lot_installation i using(bundle_ref)
              where p.tenant_id=:t and p.source_id=:s and p.bundle_ref=:r and p.bundle=r.mapping
                and p.outcome_contract='ouf.lot-outcome.v1' and i.attestation_ref=a.attestation_ref
                and i.ingestion_attestation='ingestion:'||substring(a.candidate_hash from 8)))
            or ((j.state='READY' or (:csv and j.state='HELD')) and (cast(:id as uuid) is not null or :csvHead)
              and exists(select from ouf_udp.lot_control_ready ok where ok.attestation_ref=a.attestation_ref)
              and exists(select from ouf_udp.lot_control c where c.kind='install'
                and c.tenant_id=:t and c.source_id=:s and c.bundle_ref=:r)
              and not exists(select from ouf_udp.lot_installation i where i.bundle_ref=:r)
              and not exists(select from ouf_udp.lot_profile p where p.bundle_ref=:r
                and (p.revoked or not p.enabled or p.bundle<>r.mapping))
              and not exists(select from ouf_udp.api_source_block b where b.tenant_id=:t and b.source_id=:s)
              and not exists(select from ouf_udp.api_property_retirement d
                where d.tenant_id=:t and d.source_id=:s and d.publication_ref<>:r
                  and exists(select from jsonb_array_elements(r.mapping->'include') leaf
                    where leaf#>>'{target,propertyIri}'=d.property_iri)))
          )
        """.formatted(validity,csv?csvTime:"r.created_at",udpReceipt))
        .param("t",tenant).param("s",source).param("r",ref).param("key",partitionKey)
        .param("historical",historical).param("csvHead",headScope!=null)
        .param("csv",csv).param("contracts",JSON.valueToTree(LotCompatibility.CONTRACTS).toString())
        .param("id",attestation,java.sql.Types.OTHER).param("h",digest,java.sql.Types.VARCHAR)
        .query().listOfRows();
    if(jobs.size()!=1)throw denied();
    var job=jobs.getFirst();
    var mapping=LotContract.read((String)job.get("mapping"));
    if(headScope!=null && !headScope.equals(mapping.get("scope")))throw denied();
    if("HELD".equals(job.get("state"))){
      String reason=(String)job.get("reason");
      if(reason!=null && LotRetry.RESUMABLE.contains(reason))throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
      throw new InstallHeld(reason);
    }
    if(!csv && Boolean.TRUE.equals(job.get("expired")))throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
    if("READY".equals(job.get("state")))throw job.get("reason")==null?new Installing():new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
    if(csv && !historical && job.get("version")!=null)
      installations.put(List.of(tenant,source,ref),new LotRowCache.Known((String)job.get("version"),mapping));
    return mapping;
  }

  /** The first attempt is running and takes a few seconds. After a failure the usual wait applies. */
  static final class Installing extends ResponseStatusException {
    Installing(){super(HttpStatus.SERVICE_UNAVAILABLE);}
  }

  static final class InstallHeld extends ResponseStatusException {
    InstallHeld(String reason){super(HttpStatus.CONFLICT,LotRetry.installReason(reason));}
  }

  void requireOwner(JsonNode scope){
    CsvRunAuthority.requireOwner(db,str(scope,"tenant"),str(scope,"sourceId"),str(scope,"bundleRef"));
  }

  // Keep the source and partition fences of readHead through the aggregate.
  // Only UDP refusals belong here. Onboarding already counts its own exclusions.
  ObjectNode quarantine(JsonNode query){
    return tx.execute(status->{
      var current=readHead(query);
      var answer=JSON.createObjectNode().put("contract",LotGroupIntake.QUARANTINE);
      var groups=answer.putArray("groups");
      if(current.get("visibleHash").isNull())return answer;
      String source=str(query.get("scope"),"sourceId");
      db.sql("""
          select q.code,min(g.recorded_at),count(distinct q.ordinal)
          from ouf_udp.lot_generation g join ouf_udp.lot_rejection q on q.candidate_id=g.candidate_id
          where g.visible_hash=:visible group by q.code order by q.code
          """).param("visible",str(current,"visibleHash")).query((rs,n)->groups.addObject()
              .put("sourceId",source).put("reason",rs.getString(1))
              .put("oldestAt",rs.getObject(2,java.time.OffsetDateTime.class).toInstant().toString())
              .put("count",rs.getLong(3))).list();
      return answer;
    });
  }

  ObjectNode readHead(JsonNode query){
    var scope=query.get("scope");
    String tenant=str(scope,"tenant"),source=str(scope,"sourceId"),ref=str(scope,"bundleRef");
    String requested=str(query,"partitionKey");
    String partition=LotIntake.Scope.partition(query);
    return tx.execute(status->{
      // Also fences the absent partition against first intake. The partition row lock
      // fences the present pointer against promotion, even across bundle versions.
      ApiQuarantineService.lockSource(db,tenant,source);
      boolean csv=isCsv(db,tenant,source,ref);
      if(!csv && !partitionKey.equals(requested))throw denied();
      if(csv && !auth.periodicTenant(tenant))throw denied();
      var pinned=csv?proof(tenant,source,ref,null,null,true,scope,false):installed(tenant,source,ref,null,null);
      if(!scope.equals(pinned.get("scope")))throw denied();
      var pointer=db.sql("select seq,visible_hash from ouf_udp.lot_partition where id=:p for update")
          .param("p",partition).query().listOfRows();
      ObjectNode proof=query.deepCopy();
      if(pointer.isEmpty()){
        // A differently keyed native lot for this vertical is evidence against a fresh origin.
        if(!csv && hasHistory(scope))throw denied();
        return origin(proof);
      }
      if(pointer.size()!=1)throw denied();
      var state=pointer.getFirst();
      long sequence=(Long)state.get("seq");
      String visible=(String)state.get("visible_hash");
      if(sequence==0 && visible==null){
        boolean unpublished=db.sql("""
            select exists(select from ouf_udp.lot_candidate where partition_id=:p and lot->>'sequenceNo'='1')
              and not exists(select from ouf_udp.lot_generation g where partition_id=:p
                and not exists(select from ouf_udp.lot_build b where b.visible_hash=g.visible_hash and b.state<>'PUBLISHED'))
            """).param("p",partition).query(Boolean.class).single();
        if(!unpublished)throw denied();
        // CSV owners recheck the promoted base before each remaining handoff. A stopped lot leaves the origin free.
        if(csv || LotPlace.released(db,partition))return origin(proof);
        throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
      }
      if(sequence<=0 || visible==null)throw denied();
      var current=db.sql("""
          select c.id,c.bundle_ref,c.lot::text,c.outcome::text from ouf_udp.lot_generation g
          join ouf_udp.lot_candidate c on c.id=g.candidate_id and c.partition_id=g.partition_id
          join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref
          where g.partition_id=:p and p.tenant_id=:t and p.source_id=:s and g.seq=:n and g.visible_hash=:h
            and c.state='PROMOTED' and c.receipt is not null and c.refused_hash is null
            and exists(select from ouf_udp.lot_current x where x.visible_hash=g.visible_hash)
          """).param("p",partition).param("t",tenant).param("s",source).param("n",sequence).param("h",visible)
          .query().listOfRows();
      if(current.size()!=1)throw denied();
      var row=current.getFirst();
      String currentRef=(String)row.get("bundle_ref");
      var currentPin=ref.equals(currentRef)?pinned:
          csv?csvPredecessor(tenant,source,currentRef):installed(tenant,source,currentRef,null,null);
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

  private static ObjectNode origin(ObjectNode proof){
    return proof.put("sequenceNo",0).putNull("lotId").putNull("ingestionRunId")
        .putNull("outcomeHash").putNull("visibleHash");
  }

  static ResponseStatusException denied(){return new ResponseStatusException(HttpStatus.FORBIDDEN);}
}
