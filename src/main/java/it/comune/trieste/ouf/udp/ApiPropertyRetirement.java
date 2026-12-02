package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.http.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** The immutable Onboarding publication authorizes the mutation. Ingestion only drives bounded batches. */
@RestController
@ConditionalOnExpression("${ouf.udp.execution.enabled:false} && ${ouf.udp.schema-change.enabled:false}")
class ApiPropertyRetirement {
  static final String PATH=HandoffApi.LEGACY_PATH+"/property-retirements";
  private static final int BATCH_SIZE=32;
  private static final String SUPPORT = """
      from ouf_udp.current_property_contribution c
      join ouf_udp.handoff_intake h using(handoff_id)
      join ouf_udp.urban_object_record u using(urban_object_id)
      left join ouf_udp.api_property_profile pin using(handoff_id)
      join ouf_udp.api_property_retirement r on r.tenant_id=:tenant and r.source_id=:source
        and r.type_code=:type and r.canonical_type=:canonical and r.property_iri=:property and r.publication_ref=:publication
      where u.tenant_id=:tenant and u.canonical_type=:canonical and u.status='ACTIVE'
        and h.source_id=:source and c.source_id=h.source_id and h.type_code=:type
        and c.property_iri=:property and jsonb_exists(h.payload_json,'apiObservation')
        and r.publication_ref<>h.payload_json #>> '{contractRefs,bundleRef}'
        and coalesce(pin.publication_activated_at<r.publication_activated_at,h.received_at<=r.verified_before)
      """;
  private final JdbcClient db;
  private final ObjectMapper json;
  private final TransactionTemplate tx;
  private final PublishedRuntimeConfiguration publications;
  private final CanonicalMaterializer materializer;
  private final SpatialMaterializer spatial;
  private final RuntimeIntakeAuthorization authorization;
  private final GovernedIdentityScopeLock identityScope;
  private final GovernedIdentityIndexBackfill identityIndex;

  ApiPropertyRetirement(JdbcClient db,ObjectMapper json,TransactionTemplate tx,
      PublishedRuntimeConfiguration publications,CanonicalMaterializer materializer,SpatialMaterializer spatial,
      RuntimeIntakeAuthorization authorization,GovernedIdentityScopeLock identityScope,
      GovernedIdentityIndexBackfill identityIndex) {
    this.db=db;
    this.json=json;
    this.tx=tx;
    this.publications=publications;
    this.materializer=materializer;
    this.spatial=spatial;
    this.authorization=authorization;
    this.identityScope=identityScope;
    this.identityIndex=identityIndex;
  }

  record Command(String sourceId,String typeCode,String publicationRef,String propertyIri) {}
  record Result(int processedObjects,boolean done) {}

  @PostMapping(PATH)
  ResponseEntity<Result> retire(@RequestBody Command command,HttpServletRequest request) {
    if(command==null || !valid(command.sourceId()) || !valid(command.typeCode())
        || !valid(command.publicationRef()) || !valid(command.propertyIri()))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_PROPERTY_RETIREMENT_INVALID");
    String tenant=authorization.requireOutcomes(request,command.sourceId(),null);
    try {
      // For legacy handoffs, receipt before this live owner read is ordering evidence.
      var verifiedBefore=db.sql("select clock_timestamp()").query(OffsetDateTime.class).single();
      var published=publications.resolveActiveForSource(command.publicationRef(),command.typeCode(),command.sourceId());
      verifyRetirement(command,published);
      var activatedAt=PublishedRuntimeConfiguration.publicationActivatedAt(published.bundle());
      if(activatedAt==null)throw denied();
      var result=tx.execute(status->batch(tenant,command,published,activatedAt,verifiedBefore));
      return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(result);
    } catch(SpatialMaterializer.WithdrawalReview review) {
      tx.executeWithoutResult(status->spatial.recordWithdrawalReview(review));
      throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_SPATIAL_AUTHORITY_CONFLICT");
    } catch(PublicationAccessFailure failure) {
      if(!failure.retryable())throw denied();
      var response=ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE);
      if(failure.retryNotBefore()!=null)
        response.header(HttpHeaders.RETRY_AFTER,
            DateTimeFormatter.RFC_1123_DATE_TIME.format(failure.retryNotBefore().atZone(ZoneOffset.UTC)));
      return response.build();
    } catch(IllegalArgumentException failure) {
      throw denied();
    }
  }

  private static void verifyRetirement(Command command,PublishedRuntimeConfiguration.Profiles published) {
    // Mere absence from a mapping cannot authorize a sweep.
    if(published.materialization().properties().stream().anyMatch(p->p.propertyIri().equals(command.propertyIri()))
        || !(published.bundle().get("retiredPropertyMappings") instanceof List<?> declarations)
        || !declarations.contains(command.propertyIri()))throw denied();
  }

  private Result batch(String tenant,Command command,PublishedRuntimeConfiguration.Profiles published,
      OffsetDateTime activatedAt,OffsetDateTime verifiedBefore) {
    String canonicalType=published.canonicalType();
    boolean acquired=db.sql("select pg_try_advisory_xact_lock(hashtextextended(:key,0))")
        .param("key","resolution:"+canonicalType).query(Boolean.class).single();
    if(!acquired)throw PublicationAccessFailure.deferred(java.time.Instant.now().plusSeconds(5));
    ApiQuarantineService.lockSource(db,tenant,command.sourceId());
    var params=Map.of("tenant",tenant,"source",command.sourceId(),"type",command.typeCode(),
        "canonical",canonicalType,"property",command.propertyIri(),
        "publication",command.publicationRef());
    db.sql("""
        insert into ouf_udp.api_property_retirement
          (tenant_id,source_id,type_code,canonical_type,property_iri,publication_ref,publication_activated_at,verified_before)
        values(:tenant,:source,:type,:canonical,:property,:publication,:activated,:verifiedBefore) on conflict do nothing
        """).params(params).param("activated",activatedAt).param("verifiedBefore",verifiedBefore).update();
    var targets=db.sql("select distinct c.urban_object_id "+SUPPORT+" order by c.urban_object_id limit :limit")
        .params(params).param("limit",BATCH_SIZE+1).query(UUID.class).list();
    var batch=targets.stream().limit(BATCH_SIZE).toList();
    if(batch.isEmpty())return new Result(0,true);
    var scopes=db.sql("""
        select distinct tenant_id,canonical_type,category_iri from ouf_udp.urban_object_record
        where urban_object_id in (:objects)
        """).param("objects",batch).query().listOfRows().stream()
        .map(GovernedIdentityScopeLock.Scope::object).collect(java.util.stream.Collectors.toSet());
    var identity=published.identity();
    if(identity!=null)scopes.add(new GovernedIdentityScopeLock.Scope(tenant,canonicalType,identity.categoryIri()));
    identityScope.acquireAll(scopes);
    for(UUID object:batch) {
      var locked=db.sql("""
          select tenant_id,canonical_type,category_iri from ouf_udp.urban_object_record
          where urban_object_id=:object for update
          """).param("object",object).query().singleRow();
      var scope=GovernedIdentityScopeLock.Scope.object(locked);
      if(!scopes.contains(scope))throw PublicationAccessFailure.deferred(java.time.Instant.now().plusSeconds(5));
      var cause=db.sql("""
          select h.handoff_id,h.payload_json::text payload,pin.profile::text profile
          """+SUPPORT+" and c.urban_object_id=:object order by c.created_at desc,c.contribution_id limit 1")
          .params(params).param("object",object).query().singleRow();
      var profile=json.convertValue(read((String)cause.get("profile")),UdpPorts.MaterializationProfile.class);
      var coverage=identity==null || !Objects.equals(identity.categoryIri(),scope.categoryIri())
          ?null:identityIndex.beforeBindingChange(identity);
      db.sql("""
          insert into ouf_udp.api_retired_property_contribution(contribution_id,publication_ref)
          select c.contribution_id,:publication
          """+SUPPORT+" and c.urban_object_id=:object on conflict do nothing")
          .params(params).param("object",object).update();
      String handoff=(String)cause.get("handoff_id");
      spatial.refreshWithdrawn(object,handoff,profile,command.propertyIri());
      materializer.reprojectRetiredProperty(handoff,object,
          read((String)cause.get("payload")),profile,command.propertyIri());
      if(coverage!=null)identityIndex.refreshBindingChange(identity,object,coverage);
    }
    return new Result(batch.size(),targets.size()<=BATCH_SIZE);
  }

  private Map<String,Object> read(String value) {
    if(value==null)throw new IllegalStateException("UDP_PROPERTY_RETIREMENT_EVIDENCE_MISSING");
    try{return json.readValue(value,new TypeReference<Map<String,Object>>(){});}
    catch(JsonProcessingException failure){throw new IllegalStateException("UDP_PROPERTY_RETIREMENT_EVIDENCE_INVALID");}
  }

  private static boolean valid(String value) {
    return value!=null && !value.isBlank() && value.length()<=1024 && value.chars().noneMatch(Character::isISOControl);
  }

  private static ResponseStatusException denied() {
    return new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_PROPERTY_RETIREMENT_UNVERIFIED");
  }
}
