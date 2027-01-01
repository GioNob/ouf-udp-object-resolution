package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.*;
import java.security.MessageDigest;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CanonicalMaterializer {
  private final JdbcClient db;private final ObjectMapper json;private final GovernedIdentityScopeLock identityScope;
  public CanonicalMaterializer(JdbcClient db,ObjectMapper json,GovernedIdentityScopeLock identityScope){this.db=db;this.json=json;this.identityScope=identityScope;}
  @Transactional public void rememberProfile(String handoffId,String canonicalType,String bundle,UdpPorts.MaterializationProfile profile){LinkedPropertyPreview.remember(db,handoffId,canonicalType,bundle,profile);}
  @Transactional public Result materialize(String handoffId,UUID urbanObjectId,Map<String,Object> handoff,UdpPorts.MaterializationProfile profile){
    if(handoff.containsKey(RowPropertyProvenance.KEY))throw RowPropertyProvenance.unverified();
    return materialize(handoffId,urbanObjectId,handoff,profile,false);
  }
  @Transactional public Result materialize(String handoffId,UUID urbanObjectId,Map<String,Object> handoff,
      UdpPorts.MaterializationProfile profile,Map<String,Object> editorialEvidence){
    return materialize(handoffId,urbanObjectId,handoff,profile,editorialEvidence,null);
  }
  @Transactional public Result materialize(String handoffId,UUID urbanObjectId,Map<String,Object> handoff,
      UdpPorts.MaterializationProfile profile,Map<String,Object> editorialEvidence,OffsetDateTime publishedAt){
    if(handoff.containsKey(RowPropertyProvenance.KEY)!=!editorialEvidence.isEmpty())
      throw RowPropertyProvenance.unverified();
    return materialize(handoffId,urbanObjectId,handoff,profile,false,false,editorialEvidence,publishedAt,null);
  }
  @Transactional public Result applyAuthorityDecision(String handoffId,UUID urbanObjectId,Map<String,Object> handoff,UdpPorts.MaterializationProfile profile){
    return materialize(handoffId,urbanObjectId,handoff,profile,true);
  }
  private Result materialize(String handoffId,UUID urbanObjectId,Map<String,Object> handoff,UdpPorts.MaterializationProfile profile,boolean refresh){
    return materialize(handoffId,urbanObjectId,handoff,profile,refresh,false,Map.of(),null,null);
  }
  @Transactional public void reprojectWithdrawn(String handoffId,UUID urbanObjectId,Map<String,Object> handoff,UdpPorts.MaterializationProfile profile){
    materialize(handoffId,urbanObjectId,handoff,profile,false,true,Map.of(),null,null);
  }
  @Transactional public void reprojectRetiredProperty(String originalHandoff,UUID object,Map<String,Object> original,
      UdpPorts.MaterializationProfile profile,String property){
    var rule=profile.properties().stream().filter(p->p.propertyIri().equals(property)).findFirst()
        .orElseThrow(()->new IllegalStateException("UDP_PROPERTY_RETIREMENT_EVIDENCE_MISSING"));
    var scoped=new UdpPorts.MaterializationProfile(profile.policyRef(),List.of(rule),
        profile.bitemporalProperties().contains(property)?Set.of(property):Set.of(),profile.checkpointInterval());
    materialize(originalHandoff,object,original,scoped,false,true,Map.of(),null,property);
  }
  private Result materialize(String handoffId,UUID urbanObjectId,Map<String,Object> handoff,
      UdpPorts.MaterializationProfile profile,boolean refresh,boolean withdrawalOnly,Map<String,Object> editorialEvidence,
      OffsetDateTime publishedAt,String retiredProperty){
    Map<String,Object> scope=db.sql("select tenant_id,canonical_type,category_iri from ouf_udp.urban_object_record where urban_object_id=:id")
        .param("id",urbanObjectId).query().singleRow();
    identityScope.acquire(String.valueOf(scope.get("tenant_id")),String.valueOf(scope.get("canonical_type")),(String)scope.get("category_iri"));
    if(!withdrawalOnly&&profile.properties().stream().anyMatch(r->r.reconciliation()!=null)){
      var sourceIdentity=HandoffIntakeService.object(handoff,"sourceIdentity");
      if(db.sql("select 1 from ouf_udp.source_binding b join ouf_udp.urban_object_record o on o.urban_object_id=b.urban_object_id where b.source_id=:s and b.type_code=:t and b.source_object_id=:record and b.urban_object_id=:u and o.tenant_id=:tenant and o.status='ACTIVE'").param("s",sourceIdentity.get("sourceId")).param("t",sourceIdentity.get("typeCode")).param("record",sourceIdentity.get("sourceObjectId")).param("u",urbanObjectId).param("tenant",scope.get("tenant_id")).query(Integer.class).optional().isEmpty())throw new IllegalArgumentException("UDP_PROPERTY_IDENTITY_BINDING_REQUIRED");
      Object tenant=handoff.get("tenantId");if(tenant!=null&&!tenant.equals(scope.get("tenant_id")))throw new IllegalArgumentException("UDP_PROPERTY_TENANT_MISMATCH");
    }
    boolean recordObservation=!refresh&&!withdrawalOnly;
    List<Map<String,Object>> old=db.sql("select observation_id,revision_id,material_change from ouf_udp.materialization_observation where handoff_id=:h").param("h",handoffId).query().listOfRows();if(recordObservation&&!old.isEmpty())return new Result((UUID)old.getFirst().get("revision_id"),(Boolean)old.getFirst().get("material_change"),true);
    boolean api=handoff.containsKey("apiObservation");
    boolean retirement=api && (withdrawalOnly || "TOMBSTONE".equals(handoff.get("operation")));
    if(!refresh && !retirement)validatePayload(handoff,profile);
    Map<String,Object> change=HandoffIntakeService.object(handoff,"changeRepresentation");String changeFingerprint=retiredProperty==null?fingerprint(change):null;FastCurrent fast=fastCurrent(urbanObjectId);if(!api&&!refresh&&editorialEvidence.isEmpty()&&profile.properties().stream().noneMatch(r->r.reconciliation()!=null)&&changeFingerprint!=null&&fast!=null&&Objects.equals(fast.bundleRef(),HandoffIntakeService.object(handoff,"contractRefs").get("bundleRef"))&&changeFingerprint.equals(fast.changeFingerprint())){observe(handoffId,urbanObjectId,fast.revisionId(),false,fast.canonicalHash(),changeFingerprint);return new Result(fast.revisionId(),false,false);}
    Map<String,Object> source=HandoffIntakeService.object(handoff,"sourceIdentity"),payload=HandoffIntakeService.object(handoff,"canonicalPayload"),refs=HandoffIntakeService.object(handoff,"contractRefs");String sourceId=HandoffIntakeService.text(source,"sourceId"),mode=HandoffIntakeService.text(change,"mode");OffsetDateTime observed=parse(source.get("observedAt"));Current current=current(urbanObjectId);if(!refresh && retiredProperty==null)validateBase(mode,change,current);
    if(retiredProperty!=null && current.revisionId==null)throw new IllegalStateException("UDP_PROPERTY_RETIREMENT_EVIDENCE_MISSING");
    if(api && !refresh && retiredProperty==null){
      db.sql("""
          insert into ouf_udp.api_property_profile(handoff_id,profile,publication_activated_at)
          values(:h,cast(:p as jsonb),:publishedAt) on conflict do nothing
          """).param("h",handoffId).param("p",write(profile)).param("publishedAt",publishedAt,Types.TIMESTAMP_WITH_TIMEZONE).update();
    }
    if(!refresh && !retirement)contribute(handoffId,urbanObjectId,handoff,profile,payload,sourceId,observed,editorialEvidence);Map<String,Object> values=new TreeMap<>(current.values);Map<String,String> labels=new TreeMap<>(current.labels);Map<String,UUID> winners=new TreeMap<>();Map<String,Object> authority=new TreeMap<>(current.authority);Map<String,LinkedPropertyReconciler.Result> reconciled=new TreeMap<>();if(api && !refresh){
      var affected=retiredProperty==null?db.sql("""
          select distinct c.property_iri from ouf_udp.property_contribution_record c
          left join ouf_udp.api_withdrawn_support w using(handoff_id)
          left join ouf_udp.api_retired_property_contribution r using(contribution_id)
          where c.urban_object_id=:u and (w.withdrawn_by=:h or (c.handoff_id=:h and r.contribution_id is not null))
          """).param("h",handoffId).param("u",urbanObjectId).query(String.class).list():List.of(retiredProperty);
      var rules=new LinkedHashMap<String,UdpPorts.PropertyRule>();
      for(var rule:profile.properties())rules.put(rule.propertyIri(),rule);
      for(String iri:affected){
        values.remove(iri);labels.remove(iri);authority.remove(iri);
        if(!rules.containsKey(iri)){
          var retained=db.sql("""
              select pin.profile::text from ouf_udp.property_contribution_record c join ouf_udp.api_property_profile pin using(handoff_id)
              left join ouf_udp.current_property_contribution active using(contribution_id)
              left join ouf_udp.api_withdrawn_support w on w.handoff_id=c.handoff_id
              where c.urban_object_id=:u and c.property_iri=:p
                and (active.contribution_id is not null or w.withdrawn_by=:h)
              order by (active.contribution_id is not null) desc,c.created_at desc,c.contribution_id limit 1
              """).param("u",urbanObjectId).param("p",iri).param("h",handoffId).query(String.class).optional();
          if(retained.isPresent()){
            var prior=json.convertValue(readMap(retained.get()),UdpPorts.MaterializationProfile.class);
            prior.properties().stream().filter(r->r.propertyIri().equals(iri)).findFirst().ifPresent(r->rules.put(iri,r));
          }
        }
      }
      profile=new UdpPorts.MaterializationProfile(profile.policyRef(),List.copyOf(rules.values()),profile.bitemporalProperties(),profile.checkpointInterval());
    }
    selectWinners(urbanObjectId,profile,values,labels,winners,authority,reconciled);
    if(api && !refresh)db.sql("""
        update ouf_udp.property_bitemporal_interval set system_to=transaction_timestamp()
        where urban_object_id=:u and system_to is null and
          (:retired is null or property_iri=:retired) and
          (not jsonb_exists(cast(:v as jsonb),property_iri) or
            (property_iri=:retired and exists(select 1 from ouf_udp.api_retired_property_contribution r
              where r.contribution_id=property_bitemporal_interval.contribution_id)))
        """).param("u",urbanObjectId).param("v",write(values)).param("retired",retiredProperty,Types.VARCHAR).update();
    recordWinningApiProvenance(winners,authority);
    recordGeometryVisibility(profile,values,winners,authority,current.authority);
    boolean lifecycle=retiredProperty==null && (retirement || api && db.sql("""
        select exists(select 1 from ouf_udp.api_source_object where urban_object_id=:u and state='RETIRED'
          and source_id=:s and type_code=:t and source_object_id=:o)
        """).param("u",urbanObjectId).param("s",sourceId).param("t",source.get("typeCode")).param("o",source.get("sourceObjectId")).query(Boolean.class).single());
    if(retiredProperty!=null && current.revisionId!=null)
      lifecycle=db.sql("""
          select exists(select 1 from ouf_udp.property_value v
            join ouf_udp.api_retired_property_contribution r using(contribution_id)
            where v.revision_id=:r and v.property_iri=:p)
          """).param("r",current.revisionId).param("p",retiredProperty).query(Boolean.class).single();
    String canonicalHash=hash(Map.of("values",values,"labels",labels)),authorityHash=hash(authority);if(!lifecycle&&canonicalHash.equals(current.canonicalHash)&&authorityHash.equals(current.authorityHash)&&datatypesMatch(current.revisionId,profile,winners)){if(recordObservation)observe(handoffId,urbanObjectId,current.revisionId,false,canonicalHash,changeFingerprint);return new Result(current.revisionId,false,false);}
    UUID revision=UUID.randomUUID();long number=db.sql("select coalesce(max(revision_no),0)+1 from ouf_udp.object_revision where urban_object_id=:u").param("u",urbanObjectId).query(Long.class).single();boolean checkpoint=current.revisionId==null||(number-1)%profile.checkpointInterval()==0;Map<String,Object> delta=checkpoint?null:delta(current.values,values);String representation=checkpoint?"FULL_CHECKPOINT":"DELTA_PATCH";
    db.sql("insert into ouf_udp.object_revision(revision_id,urban_object_id,revision_no,canonical_hash,authority_hash,authority_state,canonical_payload,access_labels,source_handoff_id,bundle_ref,semantic_publication_ref,observed_at,valid_from,valid_to,representation,base_revision_id,canonical_delta,change_fingerprint) values(:i,:u,:n,:c,:a,cast(:z as jsonb),cast(:p as jsonb),cast(:l as jsonb),:h,:b,:s,:o,:f,:t,:representation,:base,cast(:delta as jsonb),:fingerprint)")
      .param("i",revision).param("u",urbanObjectId).param("n",number).param("c",canonicalHash).param("a",authorityHash).param("z",write(authority)).param("p",checkpoint?write(values):null,Types.VARCHAR).param("l",write(labels)).param("h",handoffId).param("b",HandoffIntakeService.text(refs,"bundleRef")).param("s",HandoffIntakeService.text(refs,"semanticPublicationSetRef")).param("o",observed,Types.TIMESTAMP_WITH_TIMEZONE).param("f",parse(source.get("validFrom")),Types.TIMESTAMP_WITH_TIMEZONE).param("t",parse(source.get("validTo")),Types.TIMESTAMP_WITH_TIMEZONE).param("representation",representation).param("base",checkpoint?null:current.revisionId,Types.OTHER).param("delta",checkpoint?null:write(delta),Types.VARCHAR).param("fingerprint",changeFingerprint,Types.VARCHAR).update();
    persistValues(revision,winners,profile,reconciled,values);if(current.revisionId!=null)db.sql("insert into ouf_udp.property_value(property_value_id,revision_id,property_iri,value_json,datatype,access_label,contribution_id,reconciliation_evidence) select gen_random_uuid(),:new,p.property_iri,p.value_json,p.datatype,p.access_label,p.contribution_id,p.reconciliation_evidence from ouf_udp.property_value p where p.revision_id=:old and jsonb_exists(cast(:retained as jsonb),p.property_iri) and not exists(select 1 from ouf_udp.property_value n where n.revision_id=:new and n.property_iri=p.property_iri)").param("new",revision).param("old",current.revisionId).param("retained",write(values)).update();
    var validitySource=source;
    if(retiredProperty!=null && profile.bitemporalProperties().contains(retiredProperty) && winners.containsKey(retiredProperty)){
      var validity=db.sql("select (provenance_json->'sourceIdentity')::text from ouf_udp.property_contribution_record where contribution_id=:id")
          .param("id",winners.get(retiredProperty)).query(String.class).single();
      validitySource=readMap(validity);
    }
    bitemporal(profile,urbanObjectId,revision,winners,validitySource,reconciled);
    db.sql("insert into ouf_udp.urban_object_current_state(urban_object_id,revision_id,canonical_hash,authority_hash,authority_state,canonical_payload,access_labels,change_fingerprint) values(:u,:r,:c,:a,cast(:z as jsonb),cast(:p as jsonb),cast(:l as jsonb),:f) on conflict(urban_object_id) do update set revision_id=excluded.revision_id,canonical_hash=excluded.canonical_hash,authority_hash=excluded.authority_hash,authority_state=excluded.authority_state,canonical_payload=excluded.canonical_payload,access_labels=excluded.access_labels,change_fingerprint=excluded.change_fingerprint,updated_at=transaction_timestamp()").param("u",urbanObjectId).param("r",revision).param("c",canonicalHash).param("a",authorityHash).param("z",write(authority)).param("p",write(values)).param("l",write(labels)).param("f",changeFingerprint,Types.VARCHAR).update();
    db.sql("update ouf_udp.urban_object_record set current_revision_id=:r,revision=:n,updated_at=transaction_timestamp() where urban_object_id=:u").param("r",revision).param("n",number).param("u",urbanObjectId).update();if(recordObservation)observe(handoffId,urbanObjectId,revision,true,canonicalHash,changeFingerprint);return new Result(revision,true,false);
  }
  private void recordWinningApiProvenance(Map<String,UUID> winners,Map<String,Object> authority){
    if(winners.isEmpty())return;
    var evidence=db.sql("""
        select c.property_iri,c.row_property_provenance::text evidence
        from ouf_udp.property_contribution_record c join ouf_udp.handoff_intake h using(handoff_id)
        where c.contribution_id in (:winners) and c.row_property_provenance is not null
          and jsonb_exists(h.payload_json,'apiObservation')
        """).param("winners",winners.values()).query().listOfRows();
    for(var row:evidence){
      String property=(String)row.get("property_iri");
      if(authority.get(property) instanceof Map<?,?> prior){
        // Keep only a digest in revision authority; the evidence remains column-governed.
        var updated=new LinkedHashMap<Object,Object>();
        updated.putAll(prior);
        updated.put("rowProvenanceHash",hash(readMap((String)row.get("evidence"))));
        authority.put(property,updated);
      }
    }
  }
  private static void recordGeometryVisibility(UdpPorts.MaterializationProfile profile,Map<String,Object> values,
      Map<String,UUID> winners,Map<String,Object> authority,Map<String,Object> previous){
    for(var rule:profile.properties()){
      String iri=rule.propertyIri();
      var type=rule.canonicalType();
      if(!values.containsKey(iri) || !(authority.get(iri) instanceof Map<?,?> state))continue;
      Object contains=null;
      if(winners.containsKey(iri)){
        if(type==null || !type.list() && type.components().isEmpty())continue;
        Object value=values.get(iri);
        if(!type.list() && rule.reconciliation()!=null && "MULTI".equals(rule.reconciliation().cardinality()))
          contains=((List<?>)value).stream().anyMatch(type::itemHasGeometry);
        else contains=type.hasGeometry(value);
      }else if(previous.get(iri) instanceof Map<?,?> retained)contains=retained.get("containsGeometry");
      if(contains instanceof Boolean){
        var updated=new LinkedHashMap<>(state.size()+1);
        updated.putAll(state);updated.put("containsGeometry",contains);authority.put(iri,updated);
      }
    }
  }
  void validatePayload(Map<String,Object> handoff,UdpPorts.MaterializationProfile profile){
    var payload=HandoffIntakeService.object(handoff,"canonicalPayload");
    for(var rule:profile.properties()){
      var linked=rule.reconciliation();
      if(!payload.containsKey(rule.sourceField()) || linked!=null && linked.deletionField()!=null
          && Boolean.TRUE.equals(payload.get(linked.deletionField())))continue;
      validate(rule,payload.get(rule.sourceField()));
    }
  }
  void validate(UdpPorts.PropertyRule rule,Object value){
    var type=rule.canonicalType();
    if(type==null){
      if(CanonicalValueType.absolute(rule.datatype()) || "list".equals(rule.datatype()))throw CanonicalValueType.definitionError();
      return;
    }
    if(!type.list() && rule.reconciliation()!=null && "MULTI".equals(rule.reconciliation().cardinality())
        && value instanceof List<?> items){
      for(Object item:items)type.validateItem(item,this::validateGeometry);
    } else type.validate(value,this::validateGeometry);
  }
  private void validateGeometry(String crs,Map<?,?> geo){
    if(write(geo).getBytes(java.nio.charset.StandardCharsets.UTF_8).length>1_048_576)throw CanonicalValueType.dataError();
    String input=write(CanonicalGeometry.xy(geo));
    String status=db.sql("select status from ouf_udp.project_geometry(:g,:srid,:srid,null,false) where exists(select 1 from spatial_ref_sys where srid=:srid)")
        .param("g",input).param("srid",Integer.parseInt(crs.substring(5))).query(String.class).optional().orElse("");
    if(!"OK".equals(status))throw CanonicalValueType.dataError();
  }
  // A recheck supplies one new contribution, never another observation or cursor advance.
  @Transactional
  public Result recoverConcept(String handoff,UUID object,Map<String,Object> original,
      UdpPorts.MaterializationProfile profile,String property,String concept,JsonNode target){
    var rule=profile.properties().stream().filter(r->property.equals(r.propertyIri())).findFirst().orElseThrow();
    if(rule.reconciliation()!=null || !property.equals(rule.sourceField()))throw LotContract.invalid();
    validate(rule,concept);
    var scoped=new UdpPorts.MaterializationProfile(profile.policyRef(),List.of(rule),
        profile.bitemporalProperties().contains(property)?Set.of(property):Set.of(),profile.checkpointInterval());
    var source=HandoffIntakeService.object(original,"sourceIdentity");
    var refs=new HashMap<>(HandoffIntakeService.object(original,"contractRefs"));
    refs.put("bundleRef",target.at("/scope/bundleRef").asText());
    refs.put("semanticPublicationSetRef",target.at("/model/catalog/publicationSetId").asText());
    var derived=new HashMap<>(original);
    derived.put("contractRefs",refs);
    derived.put("canonicalPayload",Map.of(property,concept));
    derived.put("changeRepresentation",Map.of("mode","FULL_SNAPSHOT"));
    contribute(handoff,object,derived,scoped,Map.of(property,concept),HandoffIntakeService.text(source,"sourceId"),
        parse(source.get("observedAt")),Map.of());
    return materialize(handoff,object,derived,scoped,true);
  }

  private void contribute(String handoff,UUID object,Map<String,Object> envelope,UdpPorts.MaterializationProfile profile,
      Map<String,Object> payload,String source,OffsetDateTime observed,Map<String,Object> editorialEvidence){
    for(var rule:profile.properties()){
      Object value;Map<String,Object> evidence;
      if(rule.reconciliation()!=null){var row=LinkedPropertyReconciler.incoming(handoff,envelope,rule);if(row==null)continue;value=rule.normalizeGeometry(LinkedPropertyReconciler.decode(row.get("value_json")));evidence=LinkedPropertyReconciler.provenance(row);}
      else {if(!payload.containsKey(rule.sourceField()))continue;value=rule.normalizeGeometry(payload.get(rule.sourceField()));evidence=provenance(handoff,envelope,rule);}
      db.sql("insert into ouf_udp.property_contribution_record(contribution_id,urban_object_id,handoff_id,property_iri,value_json,value_hash,access_label,source_id,authority_rank,legacy_provenance_json,row_property_provenance,observed_at) values(gen_random_uuid(),:u,:h,:p,cast(:v as jsonb),:x,:l,:s,:a,cast(:e as jsonb),cast(:row as jsonb),:o)").param("u",object).param("h",handoff).param("p",rule.propertyIri()).param("v",write(value)).param("x",hash(value)).param("l",rule.accessLabel()).param("s",source).param("a",rank(rule.authorityOrder(),source)).param("e",write(evidence)).param("row",editorialEvidence.isEmpty()?null:write(editorialEvidence),Types.VARCHAR).param("o",observed,Types.TIMESTAMP_WITH_TIMEZONE).update();
    }
  }
  private void selectWinners(UUID object,UdpPorts.MaterializationProfile profile,Map<String,Object> values,Map<String,String> labels,Map<String,UUID> winners,Map<String,Object> authority,Map<String,LinkedPropertyReconciler.Result> reconciled){
    for(var rule:profile.properties()){
      if(rule.reconciliation()!=null){
        selectLinked(object,profile,rule,values,labels,winners,authority,reconciled);
        continue;
      }
      var top=PropertyEvidence.top(db,object,rule);
      if(top.isEmpty())continue;
      db.sql("insert into ouf_udp.property_policy_state(urban_object_id,property_iri,policy_ref,rule_hash) values(:u,:p,:policy,:hash) on conflict(urban_object_id,property_iri) do update set policy_ref=excluded.policy_ref,rule_hash=excluded.rule_hash").param("u",object).param("p",rule.propertyIri()).param("policy",profile.policyRef()).param("hash",PropertyEvidence.policy(rule)).update();
      var type=rule.canonicalType();
      boolean geometry=type!=null && type.containsGeometry();
      Set<String> hashes=new HashSet<>();
      for(var row:top)hashes.add(geometry?hash(contributionValue(row,rule)):String.valueOf(row.get("value_hash")));
      var human=geometryCurrentWinner(object,rule,profile.policyRef());
      if(human==null)human=humanPropertyWinner(object,rule,profile.policyRef(),top);
      if(human==null)human=humanGeometryWinner(object,rule,profile.policyRef(),top);
      if(hashes.size()>1&&human==null){
        recordConflict(object,rule.propertyIri(),top,profile);
        continue;
      }
      var winner=human==null?top.getFirst():human;
      Object winningValue=contributionValue(winner,rule);
      validate(rule,winningValue);
      values.put(rule.propertyIri(),winningValue);
      labels.put(rule.propertyIri(),String.valueOf(winner.get("access_label")));
      winners.put(rule.propertyIri(),(UUID)winner.get("contribution_id"));
      authority.put(rule.propertyIri(),Map.of("sourceId",winner.get("source_id"),"rank",winner.get("authority_rank"),
          "valueHash",geometry?hash(winningValue):winner.get("value_hash"),"accessLabel",winner.get("access_label"),
          "decisionRef",winner.getOrDefault("human_decision_ref",profile.policyRef())));
    }
  }
  private Object contributionValue(Map<String,Object> row,UdpPorts.PropertyRule rule){
    return rule.normalizeGeometry(readValue(String.valueOf(row.get("value_json"))));
  }
  private Map<String,Object> geometryCurrentWinner(UUID object,UdpPorts.PropertyRule rule,String policy){
    boolean binary64=CanonicalValueType.GEO.equals(rule.datatype());
    var rows=db.sql("select c.contribution_id,c.value_json::text value_json,c.value_hash,c.access_label,c.source_id,c.authority_rank,g.geometry_revision_id,g.source_geometry_json::text source_geometry_json from ouf_udp.urban_geometry_role_current role_view join ouf_udp.urban_geometry g on g.geometry_revision_id=role_view.geometry_revision_id join ouf_udp.current_property_contribution c on c.handoff_id=g.handoff_id and c.urban_object_id=g.urban_object_id where role_view.urban_object_id=:u and c.property_iri=:p and coalesce(g.evidence_json->>'sourceField','geometry')=:field and (c.value_json=g.source_geometry_json or :binary64 and g.source_geometry_json is not null) and (g.valid_from is null or g.valid_from<=transaction_timestamp()) and (g.valid_to is null or g.valid_to>transaction_timestamp())")
      .param("u",object).param("p",rule.propertyIri()).param("field",rule.sourceField()).param("binary64",binary64).query().listOfRows();
    if(binary64)rows=rows.stream().filter(row->Objects.equals(
        rule.normalizeGeometry(readValue((String)row.get("value_json"))),
        rule.normalizeGeometry(readValue((String)row.get("source_geometry_json"))))).toList();
    if(rows.size()!=1)return null;
    var row=rows.getFirst();int rank=rule.authorityOrder().indexOf(String.valueOf(row.get("source_id")));row.put("authority_rank",rank<0?10000:rank);
    var decision=db.sql("select decision_id from ouf_udp.human_geometry_decision where urban_object_id=:u and property_iri=:p and policy_ref=:policy and chosen_geometry_revision=:r order by decided_at desc limit 1").param("u",object).param("p",rule.propertyIri()).param("policy",policy).param("r",row.get("geometry_revision_id")).query(UUID.class).optional();
    decision.ifPresent(id->row.put("human_decision_ref","geometry-decision://"+id));return row;
  }
  private Map<String,Object> humanGeometryWinner(UUID object,UdpPorts.PropertyRule rule,String policy,List<Map<String,Object>> candidates){
    if(candidates.size()!=2)return null;
    var choices=db.sql("select d.decision_id,d.chosen_geometry_revision,g1.source_geometry_json::text old_value,g1.access_label old_label,h1.source_id old_source,g2.source_geometry_json::text candidate_value,g2.access_label candidate_label,h2.source_id candidate_source,d.previous_geometry_revision from ouf_udp.human_geometry_decision d join ouf_udp.urban_geometry g1 on g1.geometry_revision_id=d.previous_geometry_revision join ouf_udp.urban_geometry g2 on g2.geometry_revision_id=d.candidate_geometry_revision join ouf_udp.handoff_intake h1 on h1.handoff_id=g1.handoff_id join ouf_udp.handoff_intake h2 on h2.handoff_id=g2.handoff_id where d.urban_object_id=:u and d.property_iri=:property and d.policy_ref=:policy order by d.decided_at desc limit 100")
      .param("u",object).param("property",rule.propertyIri()).param("policy",policy).query().listOfRows();
    for(var choice:choices){
      Map<String,Object> before=null,after=null;
      for(var candidate:candidates){
        Object value=contributionValue(candidate,rule);
        if(Objects.equals(candidate.get("source_id"),choice.get("old_source"))&&Objects.equals(candidate.get("access_label"),choice.get("old_label"))&&Objects.equals(value,rule.normalizeGeometry(readValue(String.valueOf(choice.get("old_value"))))))before=candidate;
        if(Objects.equals(candidate.get("source_id"),choice.get("candidate_source"))&&Objects.equals(candidate.get("access_label"),choice.get("candidate_label"))&&Objects.equals(value,rule.normalizeGeometry(readValue(String.valueOf(choice.get("candidate_value"))))))after=candidate;
      }
      if(before!=null&&after!=null&&before!=after){var winner=new LinkedHashMap<>(Objects.equals(choice.get("chosen_geometry_revision"),choice.get("previous_geometry_revision"))?before:after);winner.put("human_decision_ref","geometry-decision://"+choice.get("decision_id"));return winner;}
    }return null;
  }
  private void selectLinked(UUID object,UdpPorts.MaterializationProfile profile,UdpPorts.PropertyRule rule,Map<String,Object> values,Map<String,String> labels,Map<String,UUID> winners,Map<String,Object> authority,Map<String,LinkedPropertyReconciler.Result> results){
    db.sql("insert into ouf_udp.property_policy_state(urban_object_id,property_iri,policy_ref,rule_hash) values(:u,:p,:policy,:hash) on conflict(urban_object_id,property_iri) do update set policy_ref=excluded.policy_ref,rule_hash=excluded.rule_hash").param("u",object).param("p",rule.propertyIri()).param("policy",profile.policyRef()).param("hash",PropertyEvidence.policy(rule)).update();
    var rows=PropertyEvidence.all(db,object,rule);var now=PropertyEvidence.now(db);
    var top=LinkedPropertyReconciler.top(LinkedPropertyReconciler.eligible(rows,rule,now),rule);
    var human=humanPropertyWinner(object,rule,profile.policyRef(),top);
    var result=LinkedPropertyReconciler.reconcile(rows,rule,values.get(rule.propertyIri()),now,human==null?null:(UUID)human.get("contribution_id"));
    results.put(rule.propertyIri(),result);
    var state=new LinkedHashMap<String,Object>();state.put("policyRef",profile.policyRef());state.put("rule",rule);state.put("status",result.determined()?(result.deleted()?"DELETED":"RESOLVED"):result.status());state.put("evidenceHash",result.evidenceHash());
    state.put("members",result.members());state.put("decisionRef",human==null?profile.policyRef():human.get("human_decision_ref"));
    if("CONFLICT".equals(result.status())){recordConflict(object,rule.propertyIri(),result.candidates(),profile);Object prior=authority.get(rule.propertyIri());if(prior instanceof Map<?,?> m&&m.containsKey("previousAuthority"))prior=m.get("previousAuthority");state.put("previousAuthority",prior);}
    if(result.deleted()){values.remove(rule.propertyIri());labels.remove(rule.propertyIri());}
    else if(result.determined()){
      validate(rule,result.value());
      values.put(rule.propertyIri(),result.value());labels.put(rule.propertyIri(),rule.accessLabel());winners.put(rule.propertyIri(),(UUID)result.candidates().getFirst().get("contribution_id"));
    }
    authority.put(rule.propertyIri(),state);
  }
  private void persistValues(UUID revision,Map<String,UUID> winners,UdpPorts.MaterializationProfile profile,Map<String,LinkedPropertyReconciler.Result> reconciled,Map<String,Object> values){
    for(var entry:winners.entrySet()){
      var rule=profile.properties().stream().filter(x->x.propertyIri().equals(entry.getKey())).findFirst().orElseThrow();
      var result=reconciled.get(entry.getKey());
      if(result!=null){
        db.sql("insert into ouf_udp.property_value(property_value_id,revision_id,property_iri,value_json,datatype,access_label,contribution_id,reconciliation_evidence) values(gen_random_uuid(),:r,:p,cast(:v as jsonb),:d,:l,:c,cast(:e as jsonb))").param("r",revision).param("p",entry.getKey()).param("v",write(result.value())).param("d",rule.datatype()).param("l",rule.accessLabel()).param("c",entry.getValue()).param("e",write(Map.of("rule",rule,"members",result.members(),"evidenceHash",result.evidenceHash()))).update();
      }else{
        var type=rule.canonicalType();
        String geometry=type!=null && type.containsGeometry()?write(values.get(entry.getKey())):null;
        db.sql("insert into ouf_udp.property_value(property_value_id,revision_id,property_iri,value_json,datatype,access_label,contribution_id) select gen_random_uuid(),:r,:p,coalesce(cast(:geometry as jsonb),value_json),:d,access_label,contribution_id from ouf_udp.property_contribution_record where contribution_id=:c")
            .param("r",revision).param("p",entry.getKey()).param("geometry",geometry,Types.VARCHAR).param("d",rule.datatype()).param("c",entry.getValue()).update();
      }
    }
  }
  private boolean datatypesMatch(UUID revision,UdpPorts.MaterializationProfile profile,Map<String,UUID> winners){
    if(winners.isEmpty())return true;
    var stored=db.sql("select property_iri,datatype from ouf_udp.property_value where revision_id=:r")
        .param("r",revision).query().listOfRows();
    var types=new HashMap<String,Object>();
    for(var row:stored)types.put((String)row.get("property_iri"),row.get("datatype"));
    return profile.properties().stream().filter(rule->winners.containsKey(rule.propertyIri()))
        .allMatch(rule->Objects.equals(rule.datatype(),types.get(rule.propertyIri())));
  }
  private FastCurrent fastCurrent(UUID object){List<Map<String,Object>> rows=db.sql("select s.revision_id,s.canonical_hash,s.change_fingerprint,r.bundle_ref from ouf_udp.urban_object_current_state s join ouf_udp.object_revision r using(revision_id) where s.urban_object_id=:u").param("u",object).query().listOfRows();if(rows.isEmpty())return null;var r=rows.getFirst();return new FastCurrent((UUID)r.get("revision_id"),String.valueOf(r.get("canonical_hash")),Objects.toString(r.get("change_fingerprint"),null),(String)r.get("bundle_ref"));}
  private Current current(UUID object){List<Map<String,Object>> rows=db.sql("select revision_id,canonical_hash,authority_hash,authority_state::text authority,canonical_payload::text payload,access_labels::text labels from ouf_udp.urban_object_current_state where urban_object_id=:u").param("u",object).query().listOfRows();if(rows.isEmpty())return new Current(null,"","",Map.of(),Map.of(),Map.of());Map<String,Object> r=rows.getFirst();return new Current((UUID)r.get("revision_id"),String.valueOf(r.get("canonical_hash")),String.valueOf(r.get("authority_hash")),readMap(String.valueOf(r.get("authority"))),readMap(String.valueOf(r.get("payload"))),readStringMap(String.valueOf(r.get("labels"))));}
  private void validateBase(String mode,Map<String,Object> change,Current current){if("FULL_SNAPSHOT".equals(mode))return;if(current.revisionId==null)throw new IllegalStateException("UDP_DELTA_BASE_REQUIRED");Object revision=change.get("baseRevisionRef"),content=change.get("baseContentHash");if(revision!=null&&!Set.of(current.revisionId.toString(),"revision://"+current.revisionId).contains(String.valueOf(revision)))throw new IllegalStateException("UDP_DELTA_BASE_MISMATCH");if(content!=null&&!current.canonicalHash.equals(String.valueOf(content)))throw new IllegalStateException("UDP_DELTA_BASE_MISMATCH");}
  private Map<String,Object> delta(Map<String,Object> before,Map<String,Object> after){Map<String,Object> set=new TreeMap<>();List<String> remove=new ArrayList<>();after.forEach((k,v)->{if(!Objects.equals(before.get(k),v))set.put(k,v);});before.keySet().stream().filter(k->!after.containsKey(k)).sorted().forEach(remove::add);return Map.of("set",set,"remove",remove);}
  private void bitemporal(UdpPorts.MaterializationProfile profile,UUID object,UUID revision,Map<String,UUID> winners,Map<String,Object> source,Map<String,LinkedPropertyReconciler.Result> reconciled){for(String property:profile.bitemporalProperties()){UUID contribution=winners.get(property);if(contribution==null)continue;OffsetDateTime validFrom=parse(source.get("validFrom")),validTo=parse(source.get("validTo"));if(reconciled.containsKey(property)){var rule=profile.properties().stream().filter(r->r.propertyIri().equals(property)).findFirst().orElseThrow();var interval=winningInterval(reconciled.get(property),rule);validFrom=interval[0];validTo=interval[1];}String valueHash=hash(readValue(db.sql("select value_json::text from ouf_udp.property_value where revision_id=:r and property_iri=:p").param("r",revision).param("p",property).query(String.class).single()));List<Map<String,Object>> open=db.sql("select interval_id,value_hash,valid_from,valid_to from ouf_udp.property_bitemporal_interval where urban_object_id=:u and property_iri=:p and system_to is null for update").param("u",object).param("p",property).query().listOfRows();if(!open.isEmpty()&&valueHash.equals(open.getFirst().get("value_hash"))&&Objects.equals(validFrom,open.getFirst().get("valid_from"))&&Objects.equals(validTo,open.getFirst().get("valid_to")))continue;if(!open.isEmpty())db.sql("update ouf_udp.property_bitemporal_interval set system_to=transaction_timestamp() where interval_id=:i and system_to is null").param("i",open.getFirst().get("interval_id")).update();db.sql("insert into ouf_udp.property_bitemporal_interval(interval_id,urban_object_id,property_iri,revision_id,contribution_id,value_hash,valid_from,valid_to,policy_ref) values(gen_random_uuid(),:u,:p,:r,:c,:h,:f,:t,:policy)").param("u",object).param("p",property).param("r",revision).param("c",contribution).param("h",valueHash).param("f",validFrom,Types.TIMESTAMP_WITH_TIMEZONE).param("t",validTo,Types.TIMESTAMP_WITH_TIMEZONE).param("policy",profile.policyRef()).update();}}
  @SuppressWarnings("unchecked") private static OffsetDateTime[] winningInterval(LinkedPropertyReconciler.Result result,UdpPorts.PropertyRule rule){
    if("UNBOUNDED".equals(rule.reconciliation().validity()))return new OffsetDateTime[]{null,null};
    // SINGLE equivalents all cover transaction time: their connected union supports this value.
    OffsetDateTime from=null,to=null;boolean first=true,unboundedFrom=false,unboundedTo=false;
    for(var member:result.members())for(var contribution:member.contributions()){
      var provenance=(Map<String,Object>)contribution.get("provenance");var identity=(Map<String,Object>)provenance.get("sourceIdentity");
      var f=parse(identity.get("validFrom"));var t=parse(identity.get("validTo"));
      unboundedFrom|=f==null;unboundedTo|=t==null;
      if(f!=null&&(first||from==null||f.isBefore(from)))from=f;
      if(t!=null&&(first||to==null||t.isAfter(to)))to=t;first=false;
    }return new OffsetDateTime[]{unboundedFrom?null:from,unboundedTo?null:to};
  }
  private void recordConflict(UUID object,String property,List<Map<String,Object>> rows,UdpPorts.MaterializationProfile profile){
    db.sql("insert into ouf_udp.property_conflict(conflict_id,urban_object_id,property_iri,contribution_refs,policy_ref,evidence_hash,materialization_profile) values(gen_random_uuid(),:u,:p,cast(:c as jsonb),:policy,:hash,cast(:profile as jsonb)) on conflict do nothing")
      .param("u",object).param("p",property).param("c",write(rows.stream().map(r->r.get("contribution_id")).toList())).param("policy",profile.policyRef()).param("hash",PropertyEvidence.set(rows,profile.properties().stream().filter(r->r.propertyIri().equals(property)).findFirst().orElseThrow())).param("profile",write(profile)).update();
  }
  private Map<String,Object> humanPropertyWinner(UUID object,UdpPorts.PropertyRule rule,String policy,List<Map<String,Object>> rows){
    var decisions=db.sql("select decision_id,chosen_evidence_hash from ouf_udp.human_property_decision where urban_object_id=:u and property_iri=:p and policy_ref=:policy and evidence_hash=:hash order by decided_at desc limit 1")
      .param("u",object).param("p",rule.propertyIri()).param("policy",policy).param("hash",PropertyEvidence.set(rows,rule)).query().listOfRows();
    if(decisions.isEmpty())return null;
    var d=decisions.getFirst();for(var row:rows)if(PropertyEvidence.item(row).equals(d.get("chosen_evidence_hash"))){var winner=new LinkedHashMap<>(row);winner.put("human_decision_ref","property-decision://"+d.get("decision_id"));return winner;}
    return null;
  }
  private void observe(String handoff,UUID object,UUID revision,boolean changed,String hash,String fingerprint){db.sql("insert into ouf_udp.materialization_observation(observation_id,handoff_id,urban_object_id,revision_id,material_change,canonical_hash,change_fingerprint) values(gen_random_uuid(),:h,:u,:r,:m,:c,:f)").param("h",handoff).param("u",object).param("r",revision,Types.OTHER).param("m",changed).param("c",hash).param("f",fingerprint,Types.VARCHAR).update();}
  private String fingerprint(Map<String,Object> change){List<String> fields=List.of("canonicalContentHash","geometryHash","relationshipsHash","contractEvidenceHash");if(fields.stream().anyMatch(x->change.get(x)==null||String.valueOf(change.get(x)).isBlank()))return null;Map<String,Object> parts=new TreeMap<>();fields.forEach(x->parts.put(x,change.get(x)));return hash(parts);}
  private Map<String,Object> provenance(String handoff,Map<String,Object> envelope,UdpPorts.PropertyRule rule){return Map.of("handoffRef","handoff://"+handoff,"ingestionRunId",envelope.get("ingestionRunId"),"lineageRef",envelope.get("lineageId"),"sourceIdentity",envelope.get("sourceIdentity"),"rawObjectRef",Objects.toString(envelope.get("rawObjectRef"),""),"contractRefs",envelope.get("contractRefs"),"propertyIri",rule.propertyIri());}
  private static int rank(List<String> order,String source){int i=order.indexOf(source);return i<0?10_000:i;}private static OffsetDateTime parse(Object value){return value==null?null:OffsetDateTime.parse(String.valueOf(value));}
  private String hash(Object value){try{return "sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(json.writeValueAsBytes(canonical(value))));}catch(Exception e){throw new IllegalStateException("UDP_HASH_FAILED",e);}}
  private Object canonical(Object value){if(value instanceof Map<?,?> map){Map<String,Object> sorted=new TreeMap<>();map.forEach((k,v)->sorted.put(String.valueOf(k),canonical(v)));return sorted;}if(value instanceof List<?> list)return list.stream().map(this::canonical).toList();return value;}
  private String write(Object value){try{return json.writeValueAsString(value);}catch(JsonProcessingException e){throw new IllegalArgumentException("UDP_JSON_INVALID",e);}}private Object readValue(String value){try{return json.readValue(value,Object.class);}catch(Exception e){throw new IllegalStateException(e);}}private Map<String,Object> readMap(String value){try{return json.readValue(value,new TypeReference<>(){});}catch(Exception e){throw new IllegalStateException(e);}}private Map<String,String> readStringMap(String value){try{return json.readValue(value,new TypeReference<>(){});}catch(Exception e){throw new IllegalStateException(e);}}
  private record FastCurrent(UUID revisionId,String canonicalHash,String changeFingerprint,String bundleRef){}private record Current(UUID revisionId,String canonicalHash,String authorityHash,Map<String,Object> authority,Map<String,Object> values,Map<String,String> labels){}public record Result(UUID revisionId,boolean materialChange,boolean duplicate){}
}

