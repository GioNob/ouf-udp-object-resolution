package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Preflight never installs a pin and never reads an item. */
@RestController
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotCompatibility {
  static final String PATH="/api/internal/v1/udp/mapping-compatibility";
  static final String CHECK="ouf.udp.mapping.check";
  static final List<String> CONTRACTS=List.of("ouf.row-model.v2","ouf.mapping-bundle.v1","ouf.lot-outcome.v1");
  private final RuntimeIntakeAuthorization auth;
  private final LotContract contract;
  private final PublishedRuntimeConfiguration publications;
  private final JdbcClient db;
  private final TransactionTemplate tx;

  LotCompatibility(RuntimeIntakeAuthorization auth,LotContract contract,PublishedRuntimeConfiguration publications,
                   JdbcClient db,TransactionTemplate tx){
    this.auth=auth;
    this.contract=contract;
    this.publications=publications;
    this.db=db;
    this.tx=tx;
  }

  static void plan(JsonNode b){
    boolean csv="CSV".equals(str(b.get("source"),"mode"));
    var nodes=index(b.get("nodes"),"id");
    var fields=index(b.get("include"),"field");
    var groups=index(b.get("groups"),"id");
    var targets=new HashSet<List<String>>();
    for(var n:nodes.values()){
      String portion=n.path("portion").asText();
      var parent=nodes.get(str(n,"parent"));
      String prefix=parent==null?"":parent.path("portion").asText();
      check(!csv || portion.isEmpty());
      check(prefix.equals(portion) || portion.startsWith(prefix+"/"));
      for(var hop:n.get("path")){
        for(var k:hop.get("key")){
          String context=LotOccurrence.arrayPath(k.asText());
          check(csv || portion.equals(context) || portion.startsWith(context+"/"));
        }
        if(!hop.has("recordGroup"))continue;
        var g=groups.get(str(hop,"recordGroup"));
        check(g!=null && "INCLUDE".equals(str(g,"action")) && hop.get("classIri").equals(g.get("classIri"))
            && hop.get("key").size()==g.get("key").size() && !hop.path("optionalKey").asBoolean());
        for(int i=0;i<g.get("key").size();i++){
          var source=fields.get(hop.get("key").get(i).asText());
          var target=fields.get(g.get("key").get(i).asText());
          check(source.get("reader").equals(target.get("reader")) && "IDENTITY".equals(target.at("/target/role").asText()));
        }
      }
    }
    for(var leaf:fields.values()){
      String field=str(leaf,"field"),node=str(leaf.get("target"),"node"),iri=str(leaf.get("target"),"propertyIri");
      var n=nodes.get(node);
      String portion=n==null?"":n.path("portion").asText();
      check(targets.add(List.of(node,iri)) && LotValues.READERS.contains(str(leaf,"reader")));
      if(!csv){
        check(field.matches("(?:/(?:[^~/]|~[01])*)+") && LotOccurrence.arrayPath(field).equals(LotOccurrence.arrayPath(portion)));
        for(var other:fields.keySet())check(!other.startsWith(field+"/"));
        for(var dep:leaf.path("dependsOn"))check(LotOccurrence.arrayPath(field).equals(LotOccurrence.arrayPath(dep.asText())));
      }
      if(leaf.has("constructor")){
        check("IDENTITY".equals(str(leaf,"reader")) && !leaf.has("transformations") && "PROPERTY".equals(leaf.at("/target/role").asText()));
        var inputs=index(leaf.at("/constructor/inputs"),"fieldName");
        var expected=new HashSet<>(Set.of(field));
        leaf.path("dependsOn").forEach(d->expected.add(d.asText()));
        check(inputs.keySet().equals(expected));
        if("POINT_FROM_LAT_LON_V1".equals(leaf.at("/constructor/constructorId").asText()))
          check(index(leaf.at("/constructor/inputs"),"role").keySet().equals(Set.of("lat","lon")));
      }
      if(!leaf.has("nativeList"))continue;
      check("IDENTITY".equals(str(leaf,"reader")) && "CONCEPT".equals(leaf.at("/target/role").asText())
          && "FORWARD".equals(leaf.at("/target/direction").asText()) && "FIT".equals(str(leaf,"verdict"))
          && !leaf.has("constructor") && !leaf.has("transformations") && !leaf.has("valueMapRef"));
      if("LIST".equals(leaf.at("/nativeList/kind").asText())){
        check(leaf.path("dependsOn").isEmpty() && "urn:ns:dcterms:identifier".equals(iri));
      }else{
        String producer=str(leaf.get("nativeList"),"listField");
        check(fields.containsKey(producer) && "LIST".equals(fields.get(producer).at("/nativeList/kind").asText()));
        boolean found=false;
        for(var dep:leaf.path("dependsOn"))found|=producer.equals(dep.asText());
        check(found);
      }
    }
  }

  static void nativePins(JsonNode b,PublishedRuntimeConfiguration.Profiles profiles){
    JsonNode nativeBundle=JSON.valueToTree(profiles.bundle());
    var extraction=nativeBundle.path("extractionProfile");
    var execution=extraction.at("/runtime/execution");
    var schema=b.at("/source/sourceSchemaRef");
    var authority=b.get("authorityPolicyRef");
    check(schema.equals(nativeBundle.at("/objectTypes/0/schemaRef")) && schema.equals(execution.get("sourceSchemaRef"))
        && authority.equals(execution.get("authorityPolicyRef")) && authority.asText().equals(profiles.materialization().policyRef())
        && b.at("/model/catalog/publicationSetId").equals(execution.get("semanticPublicationSetRef"))
        && b.at("/scope/bundleVersion").equals(nativeBundle.get("bundleVersion")));
    for(String pin:List.of("onboardingVersionId","configurationHash","configRevision","generation","changeRepresentationProfile")){
      if(nativeBundle.has(pin))check(b.get(pin).equals(nativeBundle.get(pin)));
      if(extraction.has(pin))check(b.get(pin).equals(extraction.get(pin)));
    }
    check(!execution.has("changeRepresentationProfile") || b.get("changeRepresentationProfile").equals(execution.get("changeRepresentationProfile")));
    for(var type:nativeBundle.path("objectTypes")){
      check(schema.equals(type.path("schemaRef")));
      if(type.has("authorityPolicyRef"))check(authority.equals(type.get("authorityPolicyRef")));
    }
    if(extraction.has("authorityPolicyRef"))check(authority.equals(extraction.get("authorityPolicyRef")));
    var projection=JSON.createObjectNode();
    var ordered=projection.putArray(str(b.get("scope"),"typeCode"));
    for(var leaf:b.get("include"))ordered.add(str(leaf,"field"));
    check(projection.equals(extraction.get("projection")));
    var rules=new HashMap<String,UdpPorts.PropertyRule>();
    for(var rule:profiles.materialization().properties())check(rules.put(rule.propertyIri(),rule)==null);
    for(var leaf:b.get("include")){
      String iri=str(leaf.get("target"),"propertyIri");
      var rule=rules.get(iri);
      check(rule!=null && rule.canonicalType()!=null && rule.reconciliation()==null
          && rule.accessLabel().equals(str(leaf,"dataAccessLabel"))
          && rule.authorityOrder().contains(str(b.get("scope"),"sourceId")));
      LotValues.type(leaf,rule,profiles.spatial());
      if(leaf.has("transformations"))check("PROPERTY".equals(leaf.at("/target/role").asText()));
      if(leaf.has("codelist")){
        var codes=index(index(b.get("valueMaps"),"valueMapRef").get(str(leaf,"valueMapRef")).at("/definition/entries"),"code");
        for(var code:leaf.at("/codelist/sentinels"))check(codes.containsKey(code.asText()));
      }
    }
    for(var n:b.get("nodes"))for(var hop:n.get("path")){
      int matched=0;
      for(var policy:nativeBundle.path("dataAccessPolicies"))
        if("RELATIONSHIP".equals(policy.path("scope").asText()) && hop.get("propertyIri").equals(policy.get("target"))){
          check(Set.of("OPEN","ANONYMOUS").contains(str(policy,"label")));
          matched++;
        }
      check(matched==1);
    }
  }

  private void verify(JsonNode candidate){
    var b=candidate.path("mapping");
    var proof=candidate.path("evidence");
    check(b.isObject() && proof.path("contractRefs").isObject());
    check(candidate.size()==3 && proof.isObject() && candidate.at("/publication/bundle").isObject()
        && b.at("/scope/tenant").equals(candidate.at("/publication/tenantId"))
        && b.at("/scope/sourceId").equals(candidate.at("/publication/sourceId")));
    var pins=JSON.createObjectNode();
    pins.set("scope",b.path("scope"));
    pins.set("revision",b.at("/model/revision"));
    pins.set("bundleHash",b.path("bundleHash"));
    contract.binding(b,pins);
    for(String key:List.of("configurationHash","configRevision","onboardingVersionId","generation","bundleHash"))
      check(b.get(key).equals(proof.get(key)));
    check(JSON.valueToTree(CONTRACTS).equals(proof.get("contracts"))
        && b.at("/model/approval/receiptRef").equals(proof.get("receiptRef"))
        && proof.path("historyAvailable").isBoolean() && proof.path("historyAvailable").asBoolean());
    str(proof,"decisionRef");
    for(var leaf:b.get("include"))if(leaf.at("/nativeList/scope").isTextual()){
      boolean attested=false;
      for(var ref:leaf.path("evidenceRefs"))for(var evidence:proof.path("evidence"))
        attested|=ref.equals(evidence.get("id")) && "ATTESTED".equals(evidence.path("kind").asText())
            && leaf.at("/nativeList/scope").equals(evidence.get("scope"));
      check(attested);
    }
    var profiles=publications.lotCandidate(b,candidate.get("publication"));
    PublishedRuntimeConfiguration.verifyExecutionRefs(profiles.bundle(),LotIntake.map(proof.path("contractRefs")));
    check(b.at("/scope/bundleRef").equals(proof.at("/contractRefs/bundleRef")));
    nativePins(b,profiles);
  }

  @PostMapping(path=PATH,consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> checkMapping(@RequestBody byte[] bytes,HttpServletRequest request){
    auth.admitMapping(request);
    var candidate=decode(bytes);
    var b=candidate.path("mapping");
    var scope=b.path("scope");
    String source=str(scope,"sourceId"),ref=str(scope,"bundleRef");
    String tenant=auth.require(request,CHECK,source,null);
    if(!tenant.equals(str(scope,"tenant")))throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    verify(candidate);
    var row=tx.execute(status->{
      ApiQuarantineService.lockSource(db,tenant,source);
      db.sql("""
          insert into ouf_udp.lot_attestation(tenant_id,source_id,bundle_ref,candidate_hash,publication_hash,bundle_hash,
            configuration_hash,config_revision,capabilities,expires_at)
          values(:t,:s,:r,:h,:pub,:b,:c,:v,cast(:caps as jsonb),clock_timestamp()+interval '24 hours')
          on conflict do nothing
          """).param("t",tenant).param("s",source).param("r",ref).param("h",hash(candidate))
          .param("pub",hash(candidate.at("/publication/bundle"))).param("b",str(b,"bundleHash")).param("c",str(b,"configurationHash")).param("v",b.get("configRevision").longValue())
          .param("caps",JSON.valueToTree(Map.of("contracts",CONTRACTS,"readers",new TreeSet<>(LotValues.READERS))).toString()).update();
      return db.sql("""
          select 'UDP' as consumer,attestation_ref as "attestationRef",configuration_hash as "configurationHash",
            config_revision as "configRevision",bundle_hash as "bundleHash",true as compatible,
            to_char(expires_at at time zone 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as "expiresAt"
          from ouf_udp.lot_attestation where tenant_id=:t and source_id=:s and bundle_ref=:r and candidate_hash=:h
            and expires_at>clock_timestamp() and not exists(select from ouf_udp.lot_profile where bundle_ref=:r and revoked)
          """).param("t",tenant).param("s",source).param("r",ref).param("h",hash(candidate)).query().listOfRows()
          .stream().findFirst().orElseThrow(()->new ResponseStatusException(HttpStatus.CONFLICT));
    });
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(row);
  }

  @org.springframework.scheduling.annotation.Scheduled(fixedDelayString="${ouf.udp.execution.poll-delay-ms:1000}")
  void installNext(){
    db.sql("""
        update ouf_udp.lot_install_job j set state='HELD',reason='EXHAUSTED'
        from ouf_udp.lot_attestation a where a.attestation_ref=j.attestation_ref and j.state='READY'
          and (a.expires_at<=clock_timestamp() or (j.attempts>=128 and j.due<=clock_timestamp()))
        """).update();
    var work=db.sql("""
        with pending as (
          select j.attestation_ref,r.mapping,r.attestations,r.candidate_hash,a.publication_hash,a.bundle_hash,
                 a.candidate_hash as expected_hash
          from ouf_udp.lot_install_job j join ouf_udp.lot_install_request r using(attestation_ref)
          join ouf_udp.lot_attestation a using(attestation_ref)
          where j.state='READY' and j.due<=clock_timestamp() and j.attempts<128 and a.expires_at>clock_timestamp()
          order by j.due,j.attestation_ref limit 1 for update of j skip locked
        )
        update ouf_udp.lot_install_job j set attempts=attempts+1,due=clock_timestamp()+interval '5 minutes'
        from pending p where p.attestation_ref=j.attestation_ref
        returning j.attestation_ref,j.attempts,p.mapping::text,p.attestations::text,p.candidate_hash,
          p.publication_hash,p.bundle_hash,p.expected_hash
        """).query().listOfRows();
    if(work.isEmpty())return;
    var row=work.getFirst();
    int attempt=(Integer)row.get("attempts");
    try{
      var mapping=read((String)row.get("mapping"));
      check(row.get("expected_hash").equals(row.get("candidate_hash")) && row.get("bundle_hash").equals(str(mapping,"bundleHash"))
          && unsigned(mapping,"bundleHash").equals(row.get("bundle_hash")));
      install(mapping,read((String)row.get("attestations")),row,attempt);
    }catch(RuntimeException failure){
      boolean retry=failure instanceof PublicationAccessFailure remote && remote.retryable();
      var due=OffsetDateTime.now();
      if(retry)due=LotPromotion.nextAttempt(attempt,(PublicationAccessFailure)failure);
      db.sql("""
          update ouf_udp.lot_install_job j set due=:due,
            state=case when :retry and attempts<128 and :due<a.expires_at then 'READY' else 'HELD' end,
            reason=case when not :retry then 'INVALID' when attempts>=128 or :due>=a.expires_at
              then 'EXHAUSTED' else 'PUBLICATION_UNAVAILABLE' end
          from ouf_udp.lot_attestation a where a.attestation_ref=j.attestation_ref and j.attestation_ref=:ref
            and j.attempts=:attempt and j.state='READY' and j.due>clock_timestamp()
          """).param("due",due).param("retry",retry).param("ref",row.get("attestation_ref")).param("attempt",attempt).update();
    }
  }

  private void install(JsonNode b,JsonNode attestations,Map<String,Object> request,int attempt){
    var scope=b.get("scope");
    check(attestations.isArray() && attestations.size()==2);
    var pair=index(attestations,"consumer");
    check(pair.keySet().equals(Set.of("INGESTION_RUNTIME","UDP")));
    for(var a:pair.values()){
      check(a.size()==7 && a.path("compatible").isBoolean() && a.get("compatible").asBoolean());
      for(String k:List.of("configurationHash","configRevision","bundleHash"))check(b.get(k).equals(a.get(k)));
      check(OffsetDateTime.parse(str(a,"expiresAt")).isAfter(OffsetDateTime.now()));
    }
    check(request.get("attestation_ref").toString().equals(str(pair.get("UDP"),"attestationRef")));
    var live=publications.lotPublication(b);
    nativePins(b,live);
    check(request.get("publication_hash").equals(hash(live.bundle())));
    tx.executeWithoutResult(status->{
      String ref=str(scope,"bundleRef"),tenant=str(scope,"tenant"),source=str(scope,"sourceId");
      ApiQuarantineService.lockSource(db,tenant,source);
      db.sql("""
          insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,enabled,outcome_contract)
          values(:r,:t,:s,cast(:b as jsonb),true,'ouf.lot-outcome.v1') on conflict do nothing
          """).param("r",ref).param("t",tenant).param("s",source).param("b",b.toString()).update();
      var udp=UUID.fromString(str(pair.get("UDP"),"attestationRef"));
      var ingestion=str(pair.get("INGESTION_RUNTIME"),"attestationRef");
      check(udp.equals(request.get("attestation_ref")) && !udp.toString().equals(ingestion));
      db.sql("""
          insert into ouf_udp.lot_installation(bundle_ref,attestation_ref,ingestion_attestation)
          select bundle_ref,attestation_ref,:i from ouf_udp.lot_attestation
          where bundle_ref=:r and attestation_ref=:u and candidate_hash=:h and expires_at>clock_timestamp()
            and :expiry>clock_timestamp() on conflict do nothing
          """).param("i",ingestion).param("u",udp).param("r",ref).param("h",request.get("candidate_hash"))
          .param("expiry",OffsetDateTime.parse(str(pair.get("INGESTION_RUNTIME"),"expiresAt"))).update();
      check(db.sql("""
          select exists(select from ouf_udp.lot_authorized a join ouf_udp.lot_installation i using(bundle_ref)
             where a.bundle_ref=:r and i.attestation_ref=:u and i.ingestion_attestation=:i and a.bundle=cast(:b as jsonb))
          """).param("r",ref).param("i",ingestion).param("u",udp).param("b",b.toString()).query(Boolean.class).single());
      check(db.sql("""
          update ouf_udp.lot_install_job set state='INSTALLED',reason=null where attestation_ref=:u
            and attempts=:attempt and due>clock_timestamp() and state='READY'
          """).param("u",udp).param("attempt",attempt).update()==1);
    });
  }

  @ExceptionHandler({IllegalArgumentException.class,FrozenContractValidator.ContractViolation.class})
  ResponseEntity<?> invalidCandidate(){return ResponseEntity.unprocessableEntity().build();}
}
