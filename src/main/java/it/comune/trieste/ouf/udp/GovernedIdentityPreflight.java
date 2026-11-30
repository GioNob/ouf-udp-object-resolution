package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Explicit, bounded-by-scope preactivation rebuild of a frozen Onboarding proposal. */
@Service
public class GovernedIdentityPreflight {
  private final JdbcClient db;
  private final ObjectMapper json;
  private final GovernedIdentityIndexBackfill index;
  private final GovernedIdentityScopeLock locks;
  public GovernedIdentityPreflight(JdbcClient db,ObjectMapper json,GovernedIdentityIndexBackfill index,GovernedIdentityScopeLock locks){
    this.db=db;this.json=json;this.index=index;this.locks=locks;
  }

  @Transactional public Attestation prepare(String sourceId,String configurationHash,
      Map<String,Object> configuration,TrustedHumanContext actor){
    actor.require("urban.identity.preflight");
    if(sourceId==null||sourceId.isBlank()||configuration==null
        ||!hash(configuration).equals(configurationHash))throw invalid("CONFIGURATION_HASH");
    var semantic=object(configuration,"semanticMapping");
    var source=object(semantic,"sourceType");
    if(!sourceId.equals(source.get("sourceId")))throw invalid("SOURCE");
    var udp=object(object(object(configuration,"extractionProfile"),"runtime"),"udp");
    var resolution=object(udp,"resolution");
    var compositions=PublishedRuntimeConfiguration.compositions(semantic);
    var types=new PublishedValueTypes();
    if(configuration.get("semanticReferenceBindings") instanceof List<?> bindings){
      for(Object item:bindings){
        var binding=PublishedValueTypes.object(item);
        if(PublishedValueTypes.hasEmbeddedDefinition(binding)){
          types.embedded(binding,definition->PublishedRuntimeConfiguration.canonicalPublicationHash(json,definition));
          continue;
        }
        types.recordReference(binding);
        if(binding.containsKey("definition")){
          var definition=PublishedValueTypes.object(binding.get("definition"));
          if(!(definition.get("vocabularyRef") instanceof String vocabulary) || !CanonicalValueType.absolute(vocabulary))
            throw CanonicalValueType.definitionError();
        }
      }
    }
    var materialization=PublishedRuntimeConfiguration.materialization(json,object(udp,"materialization"),compositions,types);
    Set<String> mapped=new HashSet<>(compositions.keySet());
    if(!(semantic.get("propertyMappings") instanceof List<?> mappings)||(mappings.isEmpty()&&mapped.isEmpty()))throw invalid("MAPPING");
    for(Object entry:mappings){if(!(entry instanceof Map<?,?> mapping)
        ||!(mapping.get("targetPropertyIri") instanceof String iri)||iri.isBlank()
        ||!mapped.add(iri))throw invalid("MAPPING");}
    Set<String> materialized=new HashSet<>();
    for(var property:materialization.properties()){
      if(!property.propertyIri().equals(property.sourceField())
          ||!materialized.add(property.propertyIri()))throw invalid("MATERIALIZATION");
    }
    if(!mapped.equals(materialized))throw invalid("MATERIALIZATION");
    String canonicalClass=PublishedRuntimeConfiguration.text(object(resolution,"governedIdentity"),"canonicalClass");
    if(!(semantic.get("targetClasses") instanceof List<?> classes)
        ||classes.stream().noneMatch(c->c instanceof Map<?,?> target
            &&canonicalClass.equals(target.get("classIri"))))throw invalid("CLASS");
    var policy=PublishedIdentityPolicy.decode(json,resolution,actor.tenantId(),sourceId,
        canonicalClass,mapped,IdentityCategory.forClass(classes,canonicalClass));
    PublishedRuntimeConfiguration.validateComparators(policy,materialization);
    // Serialize with existing scope materialization/rebuild writers. Repeated delivery of
    // the same immutable review reconciles its live proof instead of replacing coverage.
    locks.acquire(policy.tenantId(),policy.canonicalClass(),policy.categoryIri());
    String fingerprint=ScopedIdentityCandidateRepository.fingerprint(policy);
    var retained=db.sql("select attestation_id from ouf_udp.identity_preactivation_attestation where configuration_hash=:hash and source_id=:source and tenant_id=:tenant order by created_at desc,attestation_id desc limit 1")
        .param("hash",configurationHash).param("source",sourceId).param("tenant",actor.tenantId()).query(UUID.class).list();
    if(!retained.isEmpty()){
      var previous=read(retained.getFirst(),actor.tenantId());
      if(previous.valid()&&fingerprint.equals(previous.policyFingerprint()))return previous;
    }
    var rebuilt=index.rebuild(policy);
    UUID id=UUID.randomUUID();
    db.sql("insert into ouf_udp.identity_preactivation_attestation(attestation_id,configuration_hash,tenant_id,source_id,canonical_class,category_iri,policy_ref,policy_version,policy_fingerprint,coverage_ref,indexed_objects,actor_subject) values(:id,:hash,:tenant,:source,:class,:category,:policy,:version,:fingerprint,:coverage,:count,:actor)")
        .param("id",id).param("hash",configurationHash).param("tenant",actor.tenantId())
        .param("source",sourceId).param("class",canonicalClass).param("category",policy.categoryIri(),java.sql.Types.VARCHAR).param("policy",policy.ref())
        .param("version",policy.version()).param("fingerprint",fingerprint)
        .param("coverage",rebuilt.coverageRef()).param("count",rebuilt.indexedObjects())
        .param("actor",actor.subject()).update();
    // Only identity reviews whose original publication and scope can use this proof.
    // The normal worker reopens their pinned profiles and regenerates the choices.
    db.sql("""
        with eligible as (
          select i.issue_id,j.job_id from ouf_udp.resolution_issue i
          join ouf_udp.resolution_decision d using(resolution_decision_id)
          join ouf_udp.materialization_job j on j.handoff_id=i.handoff_id
          join ouf_udp.handoff_intake h on h.handoff_id=i.handoff_id
          where i.state='OPEN' and not i.reevaluation_pending and i.tenant_id=:tenant
            and h.source_id=:source and d.strategy_id='GOVERNED_IDENTITY'
            and d.policy_ref=:policy and d.strategy_version=:version
            and i.evidence_refs->0->>'canonicalClass'=:type and j.state='QUARANTINED'
            and j.safe_failure_code in ('UDP_RESOLUTION_REVIEW_REQUIRED','UDP_IDENTITY_REVIEW_REQUIRED')
          for update of i,j skip locked
        ), queued as (
          update ouf_udp.materialization_job j set state='READY',state_version=state_version+1,
            updated_at=transaction_timestamp(),safe_failure_code=null from eligible e
          where j.job_id=e.job_id returning e.issue_id
        )
        update ouf_udp.resolution_issue i set reevaluation_pending=true,version=version+1
        from queued q where i.issue_id=q.issue_id
        """).param("tenant",policy.tenantId()).param("source",sourceId).param("policy",policy.ref())
        .param("version",policy.version()).param("type",policy.canonicalClass()).update();
    return status(id,actor);
  }

  public Attestation status(UUID id,TrustedHumanContext actor){
    actor.require("urban.identity.preflight");
    return read(id,actor.tenantId());
  }
  public Attestation latest(String configurationHash,String sourceId,String tenantId){
    if(configurationHash==null||!configurationHash.matches("sha256:[0-9a-f]{64}")
        ||sourceId==null||sourceId.isBlank()||tenantId==null||tenantId.isBlank())
      throw invalid("QUERY");
    UUID id=db.sql("select attestation_id from ouf_udp.identity_preactivation_attestation where configuration_hash=:hash and source_id=:source and tenant_id=:tenant order by created_at desc,attestation_id desc limit 1")
        .param("hash",configurationHash).param("source",sourceId).param("tenant",tenantId)
        .query(UUID.class).list().stream().findFirst().orElseThrow(()->invalid("NOT_FOUND"));
    return read(id,tenantId);
  }
  private Attestation read(UUID id,String tenantId){
    var row=db.sql("select a.attestation_id,a.configuration_hash,a.tenant_id,a.source_id,a.canonical_class,a.category_iri,a.policy_ref,a.policy_version,a.policy_fingerprint,a.coverage_ref,a.indexed_objects, c.complete and c.coverage_ref=a.coverage_ref and c.policy_fingerprint=a.policy_fingerprint and c.field_set_hash is not null valid from ouf_udp.identity_preactivation_attestation a left join ouf_udp.identity_lookup_coverage_all c on c.tenant_id=a.tenant_id and c.canonical_class=a.canonical_class and c.category_iri is not distinct from a.category_iri and c.policy_ref=a.policy_ref and c.policy_version=a.policy_version where a.attestation_id=:id and a.tenant_id=:tenant")
        .param("id",id).param("tenant",tenantId).query().listOfRows().stream()
        .findFirst().orElseThrow(()->invalid("NOT_FOUND"));
    return new Attestation((UUID)row.get("attestation_id"),String.valueOf(row.get("configuration_hash")),
        String.valueOf(row.get("tenant_id")),String.valueOf(row.get("source_id")),
        String.valueOf(row.get("canonical_class")),String.valueOf(row.get("policy_ref")),
        String.valueOf(row.get("policy_version")),String.valueOf(row.get("policy_fingerprint")),
        String.valueOf(row.get("coverage_ref")),((Number)row.get("indexed_objects")).longValue(),
        Boolean.TRUE.equals(row.get("valid")),(String)row.get("category_iri"));
  }
  private String hash(Object value){try{return "sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
      .digest(json.copy().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS,true)
          .writeValueAsString(value).getBytes(StandardCharsets.UTF_8)));
    }catch(Exception failure){throw invalid("HASH");}}
  private static Map<String,Object> object(Map<String,Object> parent,String key){
    return PublishedRuntimeConfiguration.object(parent,key);
  }
  private static IllegalArgumentException invalid(String reason){
    return new IllegalArgumentException("UDP_IDENTITY_PREFLIGHT_"+reason);
  }
  public record Attestation(UUID attestationId,String configurationHash,String tenantId,String sourceId,
      String canonicalClass,String policyRef,String policyVersion,String policyFingerprint,
      String coverageRef,long indexedObjects,boolean valid,
      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL) String categoryIri){}
}
