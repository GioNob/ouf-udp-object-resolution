package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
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

/** Preflight never installs a pin and never reads an item. */
@RestController
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotCompatibility implements CsvOwnerFailures.DatabaseHandler {
  static final String PATH="/api/internal/v1/udp/mapping-compatibility";
  static final String CHECK="ouf.udp.mapping.check";
  private static final String LIST_IDENTIFIER="http://purl.org/dc/terms/identifier";
  // Only the frozen v2 bundle-liste may use the old fixture namespace.
  private static final String FROZEN_LIST_BUNDLE="sha256:177c52856a4919131a091022343d421f0064e1cfc67d9340a56361ae08d8fef3";
  static final List<String> CONTRACTS=List.of("ouf.row-model.v2","ouf.mapping-bundle.v1","ouf.lot-outcome.v1");
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.deferred-visibility.draining:false}") boolean draining;
  @org.springframework.beans.factory.annotation.Autowired LotHead head;
  @org.springframework.beans.factory.annotation.Autowired CsvOwnerClient ownerClient;
  @org.springframework.beans.factory.annotation.Autowired CodelistLotRecovery codelistRecovery;
  @org.springframework.beans.factory.annotation.Autowired(required=false) CodelistArtifacts.Fetch artifacts;
  @org.springframework.beans.factory.annotation.Autowired(required=false) CsvComparison versions;
  private final RuntimeIntakeAuthorization auth;
  private final LotContract contract;
  private final PublishedRuntimeConfiguration publications;
  private final JdbcClient db;
  private final TransactionTemplate tx;
  final LotWorkerCycle worker=new LotWorkerCycle(LotCompatibility.class);

  LotCompatibility(RuntimeIntakeAuthorization auth,LotContract contract,PublishedRuntimeConfiguration publications,
                   JdbcClient db,TransactionTemplate tx){
    this.auth=auth;
    this.contract=contract;
    this.publications=publications;
    this.db=db;
    this.tx=tx;
  }

  @org.springframework.beans.factory.annotation.Value("${ouf.udp.deferred-visibility.csv-max-rows:10000}")
  int csvMaxRows=10000;
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.deferred-visibility.csv-partition-key:part-0}")
  String csvPartitionKey="part-0";
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.csv-row-number.enabled:false}")
  boolean rowNumbers;

  static void plan(JsonNode b){
    plan(b,false);
  }

  static void plan(JsonNode b,boolean linksChoice){
    if(CsvColumnAccess.enabled(b))CsvColumnAccess.classification(b,linksChoice);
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
          String left=str(source,"reader"),right=str(target,"reader");
          check((csv?LotValues.keyType(left)!=null && LotValues.keyType(left).equals(LotValues.keyType(right)):left.equals(right))
              && "IDENTITY".equals(target.at("/target/role").asText()));
        }
      }
    }
    for(var leaf:fields.values()){
      if(CsvLocalKey.technical(leaf))continue;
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
        check(leaf.path("dependsOn").isEmpty() && (LIST_IDENTIFIER.equals(iri)
            || "urn:ns:dcterms:identifier".equals(iri) && FROZEN_LIST_BUNDLE.equals(unsigned(b,"bundleHash"))));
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
    str(execution,"adapterProfileRef");
    var schema=b.at("/source/sourceSchemaRef");
    var authority=b.get("authorityPolicyRef");
    if("CSV".equals(b.at("/source/mode").asText()))
      check(b.at("/source/unitProfileRef").equals(extraction.at("/selection/unitProfileRef")));
    check(schema.equals(nativeBundle.at("/objectTypes/0/schemaRef")) && schema.equals(execution.get("sourceSchemaRef"))
        && authority.equals(execution.get("authorityPolicyRef")) && authority.asText().equals(profiles.materialization().policyRef())
        && b.at("/model/catalog/publicationSetId").equals(execution.get("semanticPublicationSetRef"))
        && b.at("/scope/bundleVersion").equals(nativeBundle.get("bundleVersion")));
    check(b.get("changeRepresentationProfile").equals(nativeBundle.at("/changeRepresentationProfile/mode"))
        && b.get("onboardingVersionId").equals(nativeBundle.get("createdFromOnboardingVersion"))
        && b.get("configurationHash").equals(nativeBundle.get("configurationHash")));
    for(String pin:List.of("onboardingVersionId","configurationHash","configRevision","generation")){
      if(nativeBundle.has(pin))check(b.get(pin).equals(nativeBundle.get(pin)));
      if(extraction.has(pin))check(b.get(pin).equals(extraction.get(pin)));
    }
    if(extraction.has("changeRepresentationProfile"))check(b.get("changeRepresentationProfile").equals(extraction.get("changeRepresentationProfile")));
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
      if(CsvLocalKey.technical(leaf))continue;
      String iri=str(leaf.get("target"),"propertyIri");
      var rule=rules.get(iri);
      check(rule!=null && rule.canonicalType()!=null && rule.reconciliation()==null
          && rule.accessLabel().equals(str(leaf,"dataAccessLabel"))
          && rule.authorityOrder().contains(str(b.get("scope"),"sourceId")));
      LotValues.type(leaf,rule,profiles.spatial());
      if(leaf.has("transformations"))check("PROPERTY".equals(leaf.at("/target/role").asText()));
      if(leaf.has("codelist") && !CodelistValueVerifier.controlled(leaf)){
        var codes=index(index(b.get("valueMaps"),"valueMapRef").get(str(leaf,"valueMapRef")).at("/definition/entries"),"code");
        for(var code:leaf.at("/codelist/sentinels"))check(codes.containsKey(code.asText()));
      }
    }
    if(CsvColumnAccess.enabled(b)){
      if(CsvLocalKey.present(b))CsvLocalKey.publication(b,nativeBundle);
      else CsvColumnAccess.verifyPublication(b,nativeBundle);
      check(rules.size()==nativeBundle.at("/extractionProfile/runtime/udp/materialization/properties").size());
      return;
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

  static void exact(JsonNode object,String... keys){
    check(object.isObject() && object.size()==keys.length);
    for(String key:keys)check(object.hasNonNull(key));
  }

  static String uuid(JsonNode object,String key){
    String id=str(object,key);
    check(UUID.fromString(id).toString().equals(id));
    return id;
  }

  static void decisions(JsonNode b,JsonNode proof){
    boolean choice=CsvColumnAccess.choice(b);
    var approval=proof.path("thsApproval");
    if(choice!=approval.has(CsvColumnAccess.CHOICE) || choice && !approval.path(CsvColumnAccess.CHOICE).booleanValue())
      throw CsvColumnAccess.confirmation();
    try{
      verifyDecisions(b,proof,choice);
    }catch(IllegalArgumentException invalid){
      if(choice)throw CsvColumnAccess.confirmation();
      throw invalid;
    }
  }

  private static void verifyDecisions(JsonNode b,JsonNode proof,boolean choice){
    var nativeDecision=proof.path("nativeDecision");
    exact(nativeDecision,"decisionId","decision","challengeId","onboardingVersionId","configRevision","configurationHash");
    String id=uuid(nativeDecision,"decisionId");
    uuid(nativeDecision,"challengeId");
    check("APPROVE".equals(str(nativeDecision,"decision")));
    for(String key:List.of("onboardingVersionId","configRevision","configurationHash"))
      check(b.path(key).equals(nativeDecision.get(key)));

    var ths=proof.path("thsApproval");
    if("CSV".equals(b.at("/source/mode").asText())){
      if(choice)exact(ths,"channel","decisionId","configurationHash","receiptRef",CsvColumnAccess.CHOICE);
      else exact(ths,"channel","decisionId","configurationHash","receiptRef");
      check(id.equals(str(ths,"decisionId")) && b.get("configurationHash").equals(ths.get("configurationHash")));
    }else{
      // The API approval pins the reviewed card, independently of the native decision.
      exact(ths,"channel","decisionId","version","configurationHash","receiptRef");
      check(ths.get("version").isIntegralNumber() && ths.get("version").canConvertToInt()
          && ths.get("version").intValue()>0 && str(ths,"configurationHash").matches("sha256:[0-9a-f]{64}"));
    }
    String receipt="ths:row-model:"+uuid(ths,"decisionId");
    check("THS".equals(str(ths,"channel")) && receipt.equals(str(ths,"receiptRef"))
        && receipt.equals(str(proof,"receiptRef")) && receipt.equals(b.at("/model/approval/receiptRef").textValue()));
    for(var leaf:b.path("include"))if(CodelistValueVerifier.controlled(leaf))
      check(ths.get("decisionId").equals(leaf.at("/codelist/approval/decisionId")));
  }

  private static final List<String> CODELIST=List.of("ouf.codelist.v1");

  static JsonNode negotiated(JsonNode document,boolean controlled){
    if(!controlled)return document;
    return negotiated(document,true,false);
  }

  static JsonNode negotiated(JsonNode document,boolean controlled,boolean v2){
    if(!controlled)return document;
    CodelistV2Profiles.expect(document,"CHECK",v2,v2);
    ObjectNode core=document.deepCopy();
    core.remove("extensions");
    return core;
  }

  static void verifyCandidate(JsonNode candidate,LotContract contract){
    verifyCandidate(candidate,contract,null);
  }

  static void verifyCandidate(JsonNode candidate,LotContract contract,CodelistArtifacts.Fetch fetch){
    if("CSV".equals(candidate.at("/mapping/source/mode").asText())){
      exact(candidate,"publication","mapping","evidence","asset");
    }else exact(candidate,"publication","mapping","evidence");
    var b=candidate.get("mapping");
    var proof=candidate.get("evidence");
    if(b.has(CsvColumnAccess.CHOICE) || proof.path("thsApproval").has(CsvColumnAccess.CHOICE)){
      contract.checkChoice(b);
      decisions(b,proof);
      for(String key:List.of("onboardingVersionId","configRevision","configurationHash","bundleHash"))
        if(!b.path(key).equals(proof.get(key)))throw CsvColumnAccess.confirmation();
      if(!b.at("/model/revision").equals(proof.at("/model/revision"))
          || !b.at("/model/binding").equals(proof.at("/model/result/binding")))throw CsvColumnAccess.confirmation();
    }
    // RowPublication.check adds attestations only after both preflights.
    boolean v2=CodelistV2.bundle(b);
    if(v2)CodelistV2.require(contract.codes!=null && contract.codes.active(b),CodelistV2.UNSUPPORTED);
    if(v2)for(var doc:List.of(candidate.path("publication"),proof))
      CodelistV2.require(CodelistV2.profile(b).equals(doc.at("/extensions/0").textValue()),CodelistV2.UNSUPPORTED);
    if(CodelistValueVerifier.present(b))CodelistV2Profiles.expect(candidate.path("publication"),"CHECK",v2,v2);
    exact(negotiated(proof,CodelistValueVerifier.present(b),v2),"contracts","scope","bundleHash","onboardingVersionId","configRevision","configurationHash",
        "generation","authorityPolicyRef","changeRepresentationProfile","sourceSchemaRef","model","manifest",
        "receiptRef","thsApproval","nativeDecision");
    var model=proof.get("model");
    exact(model,"contract","tenant","analysisId","revision","source","catalog","evidence","plan","result");
    var result=model.get("result");
    exact(result,"status","binding","rules","approval");
    var pins=JSON.createObjectNode();
    pins.set("scope",proof.get("scope"));
    pins.set("revision",model.get("revision"));
    pins.set("bundleHash",proof.get("bundleHash"));
    // A mapping not yet approved gets an answer. Only what is approved waits for the version to be switched on.
    if(CodelistValueVerifier.present(b))check(contract.codes!=null && contract.codes.active(b));
    contract.publication(b);
    if(CodelistValueVerifier.present(b))CodelistExchange.CHECK_U.request(candidate);
    else contract.binding(b,pins);
    if(CodelistValueVerifier.present(b)){
      if(v2)CodelistV2Profiles.validate("model","row-model.v2.codelist-v1",model,CodelistV2.third(proof));
      else new FrozenContractValidator(JSON).validateDocument(CodelistValueVerifier.schema("row-model.v2.codelist-v1"),model);
    }else if("CSV".equals(b.at("/source/mode").asText()))contract.verifyCsvModel(model);
    if(CsvLocalKey.present(b))CsvLocalKey.model(model);
    for(String key:List.of("onboardingVersionId","configRevision","configurationHash","generation","authorityPolicyRef","changeRepresentationProfile"))
      check(b.get(key).equals(proof.get(key)));
    check(JSON.valueToTree(CONTRACTS).equals(proof.get("contracts"))
        && b.at("/source/sourceSchemaRef").equals(proof.get("sourceSchemaRef"))
        && b.at("/scope/tenant").equals(model.get("tenant"))
        && b.at("/scope/sourceId").equals(model.at("/source/sourceId"))
        && b.at("/scope/sourceId").equals(candidate.at("/publication/source/sourceId"))
        && b.at("/scope/typeCode").equals(candidate.at("/publication/objectTypes/0/typeCode"))
        && candidate.at("/publication/objectTypes").isArray() && candidate.at("/publication/objectTypes").size()==1);
    for(String key:List.of("contract","analysisId","catalog"))check(b.get("model").get(key).equals(model.get(key)));
    for(String key:List.of("binding","status","approval"))check(b.get("model").get(key).equals(result.get(key)));
    for(String key:List.of("mode","schemaHash","schemaVersion","unitProfileRef"))
      check(b.get("source").get(key).equals(model.get("source").get(key)));
    var manifest=proof.get("manifest");
    check(manifest.isObject() && model.at("/catalog/version").equals(manifest.get("version"))
        && model.at("/catalog/publicationSetId").equals(manifest.get("publicationSetId"))
        && hash(manifest).equals(model.at("/catalog/hash").textValue())
        && model.get("plan").isObject() && model.get("evidence").isArray() && result.get("rules").isArray()
        && unsigned(model,"result").equals(result.at("/binding/basisHash").textValue())
        && hash(model.get("source")).equals(result.at("/binding/profileHash").textValue())
        && hash(model.get("plan")).equals(result.at("/binding/planHash").textValue())
        && hash(result.get("rules")).equals(result.at("/approval/rulesHash").textValue()));
    if(!b.has(CsvColumnAccess.CHOICE))decisions(b,proof);
    check(model.at("/plan/leaves").isArray());
    projection(b,model);
    if(CsvLocalKey.present(b)){
      CsvLocalKey.publication(b,candidate.get("publication"));
      CsvLocalKey.require(candidate.at("/asset/fileHash").equals(candidate.at("/publication/extractionProfile/runtime/contentHash")),
          CsvLocalKey.PINS);
    }else if(CsvColumnAccess.enabled(b))CsvColumnAccess.verifyPublication(b,candidate.get("publication"));
    if("CSV".equals(b.at("/source/mode").asText())){
      PublishedRuntimeConfiguration.csvMaterialization(candidate.at("/publication/extractionProfile/runtime/udp/materialization"));
      LotOccurrence.verifyAsset(candidate,candidate.get("asset"));
    }
    var leaves=index(model.at("/plan/leaves"),"field");
    if(CodelistValueVerifier.present(b)){
      if(v2)contract.codes.v2.prepare(candidate,fetch);
      else if(fetch!=null)CodelistArtifacts.prepare(contract.codes,candidate,fetch);
      contract.binding(b,pins);
      if(!v2 && fetch==null && contract.codes.enabled && "CSV".equals(b.at("/source/mode").asText()))
        contract.codes.verifyCachedCsv(b,model.at("/source/observed"));
      for(var leaf:leaves.values())if(CodelistValueVerifier.controlled(leaf))
        contract.codes.evidence(leaf.get("codelist"));
    }
    var evidence=index(model.get("evidence"),"id");
    for(var leaf:b.get("include"))if(leaf.at("/nativeList/scope").isTextual()){
      // RowV2 binds the scope to the approved leaf. Its evidence record carries the kind.
      var approved=leaves.get(str(leaf,"field"));
      check(approved!=null && leaf.get("nativeList").equals(approved.get("nativeList"))
          && leaf.get("evidenceRefs").equals(approved.get("evidenceRefs")));
      boolean attested=false;
      for(var ref:leaf.path("evidenceRefs")){
        var item=evidence.get(ref.textValue());
        attested|=item!=null && "ATTESTED".equals(item.path("kind").textValue());
      }
      check(attested);
    }
  }

  static void projection(JsonNode b,JsonNode model){
    var plan=model.path("plan");
    CsvColumnAccess.verifyPlan(b,model);
    for(String name:List.of("groups","roots","valueMaps"))check(plan.path(name).equals(b.get(name)));
    var included=JSON.createArrayNode();
    var nodes=index(plan.path("nodes"),"id");
    var required=new HashSet<String>();
    for(var leaf:plan.path("leaves")){
      if("EXCLUDE".equals(str(leaf,"action")))continue;
      check("INCLUDE".equals(str(leaf,"action")));
      ObjectNode projected=leaf.deepCopy();
      if(CodelistValueVerifier.controlled(leaf)){
        ObjectNode c=(ObjectNode)projected.get("codelist");
        check(c.remove("evidenceRef")!=null);
        var published=index(b.get("include"),"field").get(str(leaf,"field"));
        c.set("approval",published.at("/codelist/approval"));
      }
      projected.putArray("alternatives");
      included.add(projected);
      String node=str(leaf.get("target"),"node");
      while(nodes.containsKey(node) && required.add(node))node=str(nodes.get(node),"parent");
    }
    var live=JSON.createArrayNode();
    for(var node:nodes.values())if(required.contains(str(node,"id")))live.add(node);
    var deferred=JSON.createArrayNode();
    for(var rule:model.at("/result/rules"))if("DEFERRED".equals(str(rule,"status")))deferred.add(rule);
    check(included.equals(b.get("include")) && live.equals(b.get("nodes")) && deferred.equals(b.get("obligations")));
  }

  // RowExchange reconstructs the original candidate from an archived copy of evidence.
  static String candidateHash(JsonNode candidate){
    if(!candidate.path("evidence").has("attestations"))return hash(candidate);
    ObjectNode original=candidate.deepCopy();
    ((ObjectNode)original.get("evidence")).remove("attestations");
    return hash(original);
  }

  @PostMapping(path=PATH,consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> checkMapping(@RequestBody byte[] bytes,HttpServletRequest request){
    auth.admitMapping(request);
    if(draining){
      if(versions!=null)return CsvVersionApi.waiting(5);
      throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
    }
    if(bytes.length>LotOccurrence.bodyLimit(csvMaxRows))throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE);
    check(request.getQueryString()==null);
    var candidate=decode(bytes);
    try{
      return checkMapping(candidate,request);
    }catch(IllegalArgumentException | FrozenContractValidator.ContractViolation invalid){
      if(!candidate.path("asset").has("version"))throw invalid;
      if(LotRetry.of(invalid).temporary())throw new CsvComparison.Wait(5);
      throw new CsvComparison.Refusal("CSV_DRIFT");
    }
  }

  private ResponseEntity<?> checkMapping(JsonNode candidate,HttpServletRequest request){
    var b=candidate.path("mapping");
    var scope=b.path("scope");
    String source=str(scope,"sourceId"),ref=str(scope,"bundleRef");
    String tenant=auth.require(request,CHECK,source,null);
    if(!tenant.equals(str(scope,"tenant")))throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    boolean version=candidate.path("asset").has("version");
    if(version && versions==null)throw new CsvComparison.Refusal("CSV_VERSION_DISABLED");
    boolean numbered=CsvRowNumber.admit(candidate,rowNumbers);
    contract.checkChoice(b);
    boolean v2=CodelistV2.bundle(b);
    boolean controlled=CodelistValueVerifier.present(b) && contract.codes!=null && contract.codes.active(b);
    if(v2 || CodelistV2.extension(candidate.path("publication")) || CodelistV2.extension(candidate.path("evidence")))
      CodelistV2.require(v2 && controlled,CodelistV2.UNSUPPORTED);
    if(controlled){
      auth.admitCodelist(request,CodelistExchange.CHECK_U);
      check(request.getHeader("Idempotency-Key")==null && request.getHeader("Content-Encoding")==null);
      CodelistExchange.CHECK_U.request(candidate);
    }else verifyCandidate(candidate,contract);
    boolean csv="CSV".equals(b.at("/source/mode").asText());
    if(numbered)CsvRowNumber.profile(candidate);
    if(csv){
      check(request.getHeader("Idempotency-Key")==null);
      var model=candidate.at("/evidence/model");
      LotOccurrence.verifyProfile(model.get("source"),csvMaxRows);
      int rows=version?candidate.at("/asset/rows").intValue():candidate.at("/asset/rowHashes").size();
      var declared=candidate.at("/publication/extractionProfile/runtime/execution/maxRows");
      check(rows<=csvMaxRows && (declared.isMissingNode() || rows<=declared.intValue()));
      boolean observed=false,passed=false;
      for(var evidence:model.get("evidence"))observed|="OBSERVED".equals(str(evidence,"kind"));
      for(var rule:model.at("/result/rules")){
        String status=str(rule,"status");
        passed|="PASS".equals(status);
        check("PASS".equals(status) || "FAIL".equals(status) && !"ERROR".equals(str(rule,"severity")));
      }
      check(observed && passed);
      for(var leaf:b.get("include"))check(model.at("/source/projection/columns").has(str(leaf,"field")));
    }
    boolean owner=auth.ownerBound(request);
    if((owner && !csv) || (!owner && CsvColumnAccess.enabled(b)))throw LotHead.denied();
    String digest=candidateHash(candidate);
    String evidenceHash=owner?hash(candidate.get("evidence")):null;
    long validUntil=owner?ownerClient.candidate(scope,digest,evidenceHash):0;
    if(controlled)verifyCandidate(candidate,contract,Objects.requireNonNull(artifacts));
    var profiles=publications.lotCandidate(b,candidate.get("publication"));
    check(hash(profiles.bundle()).equals(hash(candidate.get("publication"))));
    nativePins(b,profiles);
    String publicationHash=hash(candidate.get("publication"));
    ObjectNode caps=JSON.valueToTree(Map.of("contracts",CONTRACTS,"readers",new TreeSet<>(LotValues.READERS),
        "onboardingVersionId",str(b,"onboardingVersionId"),
        "adapterProfileRef",str(candidate.at("/publication/extractionProfile/runtime/execution"),"adapterProfileRef")));
    if(CodelistValueVerifier.present(b))caps.putArray("extensions").add(CodelistV2.profile(b));
    if(csv){
      var observed=candidate.at("/evidence/model/source/observed");
      caps.put("fileHash",str(observed,"fileHash")).put("rowCount",observed.get("rowCount").intValue())
          .put("unitHash",hash(b.at("/source/unitProfileRef")));
      if(version){
        var result=versions.checkCandidate(candidate,digest,(op,start,page)->{
          CsvComparison.require(tenant.equals(auth.require(request,CHECK,source,str(start,"practiceRef")))
              && tenant.equals(str(start,"tenant")) && source.equals(str(start,"sourceId")),"CSV_AUTHORITY");
          return CsvVersionApi.local(db,op,start,page,request);
        });
        CsvComparison.accepted(result);
        var asset=candidate.get("asset");
        var labels=versions.list(asset,false);
        LotOccurrence.verifyGroups(b,labels);
        caps.set("csvAsset",asset);
        caps.set("rowGroups",labels);
      }else caps.set("rowGroups",candidate.at("/asset/rowGroups"));
      // Retain the reader constraints needed to check TYPE/ENUM, without the cell literals.
      var columns=caps.putObject("csvColumns");
      for(var leaf:b.get("include")){
        String field=str(leaf,"field");
        var column=candidate.at("/evidence/model/source/projection/columns").path(field);
        var pin=columns.putObject(field).put("type",str(column,"type"));
        if(column.has("enum")){
          var hashes=pin.putObject("enumHashes");
          for(var value:column.get("enum"))hashes.put(hash(value),true);
        }
      }
    }
    if(numbered)caps.put(CsvRowNumber.CAPABILITY,true);
    if(owner)caps.put("sourceBinding","OWNER");
    if((version && owner) || CsvColumnAccess.choice(b))caps.put("evidenceHash",evidenceHash);
    if(CsvLocalKey.present(b)){
      var refs=candidate.at("/publication/extractionProfile/runtime/execution/mappingRefs");
      check(refs.isArray() && !csvPartitionKey.isBlank());
      var seen=new HashSet<String>();
      for(var refId:refs)check(refId.isTextual() && !refId.textValue().isBlank() && seen.add(refId.textValue()));
      caps.put("evidenceHash",evidenceHash).put("csvPartitionKey",csvPartitionKey);
      caps.set("mappingRefs",refs);
    }
    if(CsvColumnAccess.enabled(b))
      caps.set("columnLabels",CsvColumnAccess.handoffLabels(candidate.at("/publication/dataAccessPolicies"),b));
    if(head!=null)head.recordProfile(caps,b,candidate.get("publication"));
    var row=tx.execute(status->{
      ApiQuarantineService.lockSource(db,tenant,source);
      if(owner || controlled || version){
        Runnable authorize=()->{
          if(controlled)auth.admitCodelist(request,CodelistExchange.CHECK_U);
          if(version)CsvComparison.require(tenant.equals(auth.require(request,CHECK,source,str(b,"onboardingVersionId"))),"CSV_AUTHORITY");
          else auth.require(request,CHECK,source,null);
          if(owner)ownerClient.checkExpiry(validUntil);
        };
        authorize.run();
        RuntimeIntakeAuthorization.beforeCommit(authorize);
      }
      db.sql("""
          insert into ouf_udp.lot_attestation(tenant_id,source_id,bundle_ref,candidate_hash,publication_hash,bundle_hash,
            configuration_hash,config_revision,capabilities,expires_at)
          values(:t,:s,:r,:h,:pub,:b,:c,:v,cast(:caps as jsonb),clock_timestamp()+interval '24 hours')
          on conflict do nothing
          """).param("t",tenant).param("s",source).param("r",ref).param("h",digest)
          .param("pub",publicationHash).param("b",str(b,"bundleHash")).param("c",str(b,"configurationHash")).param("v",b.get("configRevision").longValue())
          .param("caps",caps.toString()).update();
      // Serialized by the source lock. A lost CHECK response reuses the live generation.
      db.sql("""
          insert into ouf_udp.lot_check_generation(attestation_ref,expires_at)
          select a.attestation_ref,clock_timestamp()+interval '24 hours'
          from ouf_udp.lot_attestation a
          where tenant_id=:t and source_id=:s and bundle_ref=:r and candidate_hash=:h
            and expires_at<=clock_timestamp() and capabilities=cast(:caps as jsonb)
            and not exists(select from ouf_udp.lot_check_generation g
              where g.attestation_ref=a.attestation_ref and g.expires_at>clock_timestamp())
          """).param("t",tenant).param("s",source).param("r",ref).param("h",digest)
          .param("caps",caps.toString()).update();
      var attestation=db.sql("""
          select 'UDP' as consumer,attestation_ref as "attestationRef",configuration_hash as "configurationHash",
            config_revision as "configRevision",bundle_hash as "bundleHash",true as compatible,
            to_char(lease.until_at at time zone 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as "expiresAt"
          from ouf_udp.lot_attestation a cross join lateral (
            select coalesce(max(g.expires_at),a.expires_at) as until_at
            from ouf_udp.lot_check_generation g where g.attestation_ref=a.attestation_ref
          ) lease where tenant_id=:t and source_id=:s and bundle_ref=:r and candidate_hash=:h
            and publication_hash=:pub and bundle_hash=:b and capabilities=cast(:caps as jsonb)
            and coalesce(capabilities->>'sourceBinding'='OWNER',false)=:owner
            and lease.until_at>clock_timestamp() and not exists(select from ouf_udp.lot_profile where bundle_ref=:r and revoked)
            and not exists(select from ouf_udp.lot_control where tenant_id=:t and source_id=:s and bundle_ref=:r and kind='withdrawal')
            and not exists(select from ouf_udp.lot_authority_event where tenant_id=:t and source_id=:s and bundle_ref=:r and denied)
          """).param("t",tenant).param("s",source).param("r",ref).param("h",digest).param("owner",owner)
          .param("pub",publicationHash).param("b",str(b,"bundleHash")).param("caps",caps.toString()).query().listOfRows()
          .stream().findFirst().orElseThrow(()->new ResponseStatusException(HttpStatus.CONFLICT));
      if(controlled){
        var extended=new LinkedHashMap<String,Object>(attestation);
        extended.put("extensions",List.of(CodelistV2.profile(b)));
        CodelistExchange.CHECK_U.response(candidate,read(JSON.valueToTree(extended).toString()));
        return extended;
      }
      return attestation;
    });
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(row);
  }

  // Private lookup for the two grant issuers. It never advances the installation job.
  @PostMapping(path=PATH+"/installed/{producer}",consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> installed(@PathVariable("producer") String producer,HttpServletRequest request){
    if(head!=null && !head.enabled)return installedNative(producer,request);
    return LotHeadApi.response(()->{
      if(head==null)throw LotHead.denied();
      if(!Set.of("ONBOARDING","AUTHORIZATION").contains(producer))throw LotHead.denied();
      String cap="ouf.udp.lot."+producer.toLowerCase(Locale.ROOT)+".installed.read";
      auth.admitOwner(request,producer,cap);
      var query=LotHeadApi.body(request);
      String source=str(query,"sourceId");
      String tenant=auth.require(request,cap,source,null);
      if(!tenant.equals(str(query,"tenant")))throw LotHead.denied();
      exact(grantQuery(query),"tenant","sourceId","bundleRef","candidateHash","attestationRef");
      String ref=str(query,"bundleRef"),digest=str(query,"candidateHash");
      check(digest.matches("sha256:[0-9a-f]{64}"));
      UUID id=UUID.fromString(uuid(query,"attestationRef"));
      return tx.execute(status->{
        ApiQuarantineService.lockSource(db,tenant,source);
        if(auth.ownerBound(request))CsvRunAuthority.requireOwner(db,tenant,source,ref);
        verifyGrantProfile(query,id,tenant,source,ref);
        if(LotHead.isPeriodic(db,tenant,source,ref)){
          auth.admitPeriodic(request,producer,cap);
          head.installed(tenant,source,ref,id,digest);
        }else if(LotHead.isCsv(db,tenant,source,ref)){
          head.csvInstalled(tenant,source,ref,id,digest);
        }else requireNative(tenant,source,ref,id,digest);
        return ((ObjectNode)query.deepCopy()).put("state","INSTALLED");
      });
    });
  }

  private ResponseEntity<?> installedNative(String producer,HttpServletRequest request){
    String cap="ouf.udp.lot."+producer.toLowerCase(Locale.ROOT)+".installed.read";
    auth.admitOwner(request,producer,cap);
    var input=LotControl.boundedBody(request,4096);
    check(request.getQueryString()==null);
    var query=decode(input);
    exact(grantQuery(query),"tenant","sourceId","bundleRef","candidateHash","attestationRef");
    String source=str(query,"sourceId"),ref=str(query,"bundleRef"),digest=str(query,"candidateHash");
    check(digest.matches("sha256:[0-9a-f]{64}"));
    UUID id=UUID.fromString(uuid(query,"attestationRef"));
    String tenant=auth.require(request,cap,source,null);
    if(!tenant.equals(str(query,"tenant")))throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    return tx.execute(status->{
      ApiQuarantineService.lockSource(db,tenant,source);
      if(auth.ownerBound(request))CsvRunAuthority.requireOwner(db,tenant,source,ref);
      verifyGrantProfile(query,id,tenant,source,ref);
      if(LotHead.isPeriodic(db,tenant,source,ref))return ResponseEntity.status(HttpStatus.FORBIDDEN).cacheControl(CacheControl.noStore()).build();
      if(LotHead.isCsv(db,tenant,source,ref))return LotHeadApi.response(()->{
        check(request.getHeader("Idempotency-Key")==null);
        head.csvInstalled(tenant,source,ref,id,digest);
        return ((ObjectNode)query.deepCopy()).put("state","INSTALLED");
      });
      requireNative(tenant,source,ref,id,digest);
      ObjectNode proof=query.deepCopy();
      return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(proof.put("state","INSTALLED"));
    });
  }

  private JsonNode grantQuery(JsonNode query){
    if(!query.has("extensions"))return query;
    boolean v2=CodelistV2.extension(query);
    if(!v2)check(JSON.valueToTree(CODELIST).equals(query.get("extensions")));
    else CodelistV2Profiles.expect(query,"GRANT",true,true);
    return negotiated(query,true,v2);
  }

  private void verifyGrantProfile(JsonNode query,UUID id,String tenant,String source,String ref){
    var expected=db.sql("""
        select (capabilities->'extensions')::text from ouf_udp.lot_attestation where attestation_ref=:id and tenant_id=:t
          and source_id=:s and bundle_ref=:r and jsonb_exists(capabilities,'extensions')
        """).param("id",id).param("t",tenant).param("s",source).param("r",ref).query(String.class).optional();
    boolean consistent=Objects.equals(expected.map(LotContract::read).orElse(null),query.get("extensions"));
    boolean active=contract.codes!=null && (CodelistV2.third(query)?contract.codes.supportsV3():contract.codes.supportsV2());
    if(!active)check(consistent);
    else CodelistV2.require(consistent,CodelistV2.UNSUPPORTED);
    // This very candidate was accepted with a version that is switched off now.
    if(!active && CodelistV2.extension(query))throw new CodelistV2.Disabled();
  }

  private void requireNative(String tenant,String source,String ref,UUID id,String digest){
    if(!db.sql("""
          select exists(select from ouf_udp.lot_install_job j join ouf_udp.lot_installation i using(attestation_ref)
            join ouf_udp.lot_attestation a using(attestation_ref)
            join ouf_udp.lot_authorized p on p.bundle_ref=i.bundle_ref
            where j.state='INSTALLED' and p.bundle#>>'{source,mode}'='SCHEMA' and j.attestation_ref=:id and a.candidate_hash=:hash and a.tenant_id=:t
              and a.source_id=:s and a.bundle_ref=:r and i.ingestion_attestation=:ing)
          """).param("id",id).param("hash",digest).param("t",tenant).param("s",source).param("r",ref)
          .param("ing","ingestion:"+digest.substring(7)).query(Boolean.class).single())
      throw new ResponseStatusException(HttpStatus.FORBIDDEN);
  }

  @org.springframework.scheduling.annotation.Scheduled(fixedDelayString="${ouf.udp.execution.poll-delay-ms:1000}")
  void installNext(){
    worker.run(this::installPending);
  }

  private void installPending(){
    // HELD legacy -> READY -> fresh verification -> INSTALLED. Vetoes take precedence over expiry.
    String revoked=LotRetry.REVOKED.formatted("a")+" or exists(select from ouf_udp.lot_profile p where p.bundle_ref=a.bundle_ref and (p.revoked or not p.enabled))";
    String conflict=LotRetry.CONFLICT.formatted("a");
    db.sql("""
        update ouf_udp.lot_install_job j set state='HELD',retry_since=null,
          reason=case when (%s) then 'REVOKED' else 'CONFLICT' end
        from ouf_udp.lot_attestation a where a.attestation_ref=j.attestation_ref
          and (j.state='READY' or (j.state='HELD' and j.reason='EXHAUSTED'))
          and (%s or %s) returning j.reason
        """.formatted(revoked,revoked,conflict)).query(String.class).list().forEach(reason->LotRetry.warn(LotRetry.INSTALL_HELD,reason));
    db.sql("""
        update ouf_udp.lot_install_job j set state='READY',reason=null,due=greatest(j.due,clock_timestamp()),
          retry_since=coalesce(j.retry_since,clock_timestamp())
        from ouf_udp.lot_attestation a where a.attestation_ref=j.attestation_ref and j.state='HELD'
          and j.reason in (:reasons)
          and not exists(select from ouf_udp.lot_installation i where i.attestation_ref=a.attestation_ref)
          and not (%s or %s)
        """.formatted(revoked,conflict)).param("reasons",LotRetry.RESUMABLE).update();
    // A long Retry-After can cross the reporting threshold before the next attempt.
    // Mark the same job once, without changing its due time or starting another session.
    if(contract.linksChoice || versions!=null)db.sql("""
        update ouf_udp.lot_install_job j set issue_opened_at=clock_timestamp()
        from ouf_udp.lot_install_request r join ouf_udp.lot_attestation a using(attestation_ref)
        where r.attestation_ref=j.attestation_ref and j.state='READY' and j.issue_opened_at is null
          and ((:links and r.mapping->'openLinksV1'='true'::jsonb) or jsonb_exists(a.capabilities,'csvAsset'))
          and j.retry_since is not null and (j.attempts>=128 or j.retry_since<=clock_timestamp()-interval '24 hours')
        """).param("links",contract.linksChoice).update();
    var work=db.sql("""
        with pending as (
          select j.attestation_ref,a.expires_at<=clock_timestamp() as expired,r.mapping,r.attestations,r.candidate_hash,a.publication_hash,a.bundle_hash,
                 a.candidate_hash as expected_hash,a.capabilities->>'sourceBinding' as binding,
                 a.capabilities->>'evidenceHash' as evidence_hash
          from ouf_udp.lot_install_job j join ouf_udp.lot_install_request r using(attestation_ref)
          join ouf_udp.lot_attestation a using(attestation_ref)
          where j.state='READY' and j.due<=clock_timestamp()
            and not exists(select from ouf_udp.codelist_recovery_operation w
              where w.attestation_ref=j.attestation_ref and w.kind='INSTALL'
                and w.state in ('READY','RUNNING','PROBE','PROBING'))
          order by j.due,j.attestation_ref limit 1 for update of j skip locked
        )
        update ouf_udp.lot_install_job j set attempts=attempts+1,due=clock_timestamp()+interval '5 minutes'
        from pending p where p.attestation_ref=j.attestation_ref
        returning j.attestation_ref,j.attempts,j.issue_opened_at,p.expired,p.mapping::text,p.attestations::text,p.candidate_hash,
          p.publication_hash,p.bundle_hash,p.expected_hash,p.binding,p.evidence_hash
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
      var verdict=LotRetry.of(failure);
      boolean retry=verdict.temporary();
      int backoff=row.get("issue_opened_at")==null?attempt:Math.max(5,attempt);
      var due=retry?LotRetry.next(backoff,failure):OffsetDateTime.now();
      int changed=db.sql("""
          update ouf_udp.lot_install_job j set due=:due,reason=:reason,
            state=case when :retry then 'READY' else 'HELD' end,
            retry_since=case when :retry then coalesce(retry_since,clock_timestamp()) end
          where j.attestation_ref=:ref and j.attempts=:attempt and j.state='READY' and j.due>clock_timestamp()
          """).param("due",due).param("reason",verdict.reason()).param("retry",retry)
          .param("ref",row.get("attestation_ref")).param("attempt",attempt).update();
      if(changed==1 && !retry)LotRetry.warn(LotRetry.INSTALL_HELD,verdict.reason());
    }
  }

  static Map<String,JsonNode> receipts(JsonNode b,JsonNode attestations,OffsetDateTime now){
    check(attestations.isArray() && attestations.size()==2);
    var pair=index(attestations,"consumer");
    check(pair.keySet().equals(Set.of("INGESTION_RUNTIME","UDP")));
    for(var a:pair.values()){
      boolean v2=CodelistV2.bundle(b);
      if(CodelistValueVerifier.present(b)){
        if(v2){
          CodelistV2.require(CodelistV2.profile(b).equals(a.at("/extensions/0").textValue()),CodelistV2.UNSUPPORTED);
          CodelistV2Profiles.expect(a,"INSTALL",true,true);
        }
        else check(JSON.valueToTree(CODELIST).equals(a.get("extensions")));
        if(v2)CodelistExchange.validateV2("check"+str(a,"consumer"),a);
        else CodelistExchange.validate("check"+str(a,"consumer"),a);
      }
      exact(negotiated(a,CodelistValueVerifier.present(b),v2),"consumer","attestationRef","configurationHash","configRevision","bundleHash","compatible","expiresAt");
      check(a.get("compatible").isBoolean() && a.get("compatible").asBoolean());
      for(String k:List.of("configurationHash","configRevision","bundleHash"))check(b.get(k).equals(a.get(k)));
      if(now!=null)check(OffsetDateTime.parse(str(a,"expiresAt")).isAfter(now));
    }
    uuid(pair.get("UDP"),"attestationRef");
    check(str(pair.get("INGESTION_RUNTIME"),"attestationRef").matches("ingestion:[a-f0-9]{64}"));
    return pair;
  }

  static void installPins(JsonNode b,PublishedRuntimeConfiguration.Profiles live,String publicationHash){
    nativePins(b,live);
    check(publicationHash.equals(hash(live.bundle())));
  }

  private void install(JsonNode b,JsonNode attestations,Map<String,Object> request,int attempt){
    var scope=b.get("scope");
    // Historical receipts identify the immutable owner request only.
    var pair=receipts(b,attestations,null);
    boolean expired=Boolean.TRUE.equals(request.get("expired")) || pair.values().stream()
        .anyMatch(a->!OffsetDateTime.parse(str(a,"expiresAt")).isAfter(OffsetDateTime.now()));
    check(request.get("attestation_ref").toString().equals(str(pair.get("UDP"),"attestationRef")));
    check(("ingestion:"+request.get("candidate_hash").toString().substring(7))
        .equals(str(pair.get("INGESTION_RUNTIME"),"attestationRef")));
    boolean owner="OWNER".equals(request.get("binding"));
    check(owner || !CsvColumnAccess.enabled(b));
    boolean verifyOwner=CsvLocalKey.present(b) || CsvColumnAccess.choice(b) || owner && request.get("evidence_hash")!=null;
    if(CodelistValueVerifier.present(b)){
      contract.publication(b);
      codelistRecovery.prepare(b,(UUID)request.get("attestation_ref"));
    }
    if(verifyOwner){
      contract.verifyStoredMapping(b);
      check(owner && request.get("evidence_hash") instanceof String digest && digest.matches("sha256:[0-9a-f]{64}"));
    }
    // The CHECK lease may have expired while INSTALL was queued. Reuse its exact immutable pins.
    long until=verifyOwner?ownerClient.candidate(scope,(String)request.get("candidate_hash"),(String)request.get("evidence_hash")):0;
    var live=owner?publications.csvPublication(b):publications.lotPublication(b);
    installPins(b,live,(String)request.get("publication_hash"));
    var renewal=expired?LotRecheck.resolve(db,publications,b,"INSTALL",hash(live.bundle())):null;
    tx.executeWithoutResult(status->{
      if(verifyOwner){
        ownerClient.checkExpiry(until);
        RuntimeIntakeAuthorization.beforeCommit(()->ownerClient.checkExpiry(until));
      }
      String ref=str(scope,"bundleRef"),tenant=str(scope,"tenant"),source=str(scope,"sourceId");
      ApiQuarantineService.lockSource(db,tenant,source);
      db.sql("""
          insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,enabled,outcome_contract)
          values(:r,:t,:s,cast(:b as jsonb),true,'ouf.lot-outcome.v1') on conflict do nothing
          """).param("r",ref).param("t",tenant).param("s",source).param("b",b.toString()).update();
      if(renewal!=null)renewal.recordEffect(db);
      else RuntimeIntakeAuthorization.beforeCommit(()->{
        if(pair.values().stream().anyMatch(a->!OffsetDateTime.parse(str(a,"expiresAt")).isAfter(OffsetDateTime.now())))
          throw PublicationAccessFailure.network();
      });
      var udp=UUID.fromString(str(pair.get("UDP"),"attestationRef"));
      var ingestion=str(pair.get("INGESTION_RUNTIME"),"attestationRef");
      check(udp.equals(request.get("attestation_ref")) && !udp.toString().equals(ingestion));
      db.sql("""
          insert into ouf_udp.lot_installation(bundle_ref,attestation_ref,ingestion_attestation)
          select bundle_ref,attestation_ref,:i from ouf_udp.lot_attestation
          where bundle_ref=:r and attestation_ref=:u and candidate_hash=:h and (:renewed or expires_at>clock_timestamp())
            and :expiry>clock_timestamp() on conflict do nothing
          """).param("i",ingestion).param("u",udp).param("r",ref).param("h",request.get("candidate_hash"))
          .param("renewed",renewal!=null).param("expiry",renewal!=null?renewal.until():OffsetDateTime.parse(str(pair.get("INGESTION_RUNTIME"),"expiresAt"))).update();
      // A missing permission is not a defect of this mapping. Roll back and check again later.
      if(!db.sql("select exists(select from ouf_udp.lot_authorized where bundle_ref=:r)")
          .param("r",ref).query(Boolean.class).single())throw LotHead.denied();
      check(db.sql("""
          select exists(select from ouf_udp.lot_authorized a join ouf_udp.lot_installation i using(bundle_ref)
             where a.bundle_ref=:r and i.attestation_ref=:u and i.ingestion_attestation=:i and a.bundle=cast(:b as jsonb))
          """).param("r",ref).param("i",ingestion).param("u",udp).param("b",b.toString()).query(Boolean.class).single());
      check(db.sql("""
          update ouf_udp.lot_install_job set state='INSTALLED',reason=null,retry_since=null where attestation_ref=:u
            and attempts=:attempt and due>clock_timestamp() and state='READY'
          """).param("u",udp).param("attempt",attempt).update()==1);
    });
  }

  @ExceptionHandler(PublishedRuntimeConfiguration.MissingBitemporal.class)
  ResponseEntity<?> missingBitemporal(PublishedRuntimeConfiguration.MissingBitemporal failure){
    return ResponseEntity.unprocessableEntity().body(Map.of("code",failure.getMessage()));
  }

  @ExceptionHandler(CsvRowNumber.Refused.class)
  ResponseEntity<?> refusedRowNumbers(CsvRowNumber.Refused refused){
    return ResponseEntity.unprocessableEntity().body(Map.of("code",refused.getMessage()));
  }

  @ExceptionHandler({IllegalArgumentException.class,FrozenContractValidator.ContractViolation.class})
  ResponseEntity<?> invalidCandidate(RuntimeException failure){
    org.slf4j.LoggerFactory.getLogger(LotCompatibility.class).warn("UDP_MAPPING_REFUSED cause={}",FailureTrace.of(failure));
    return ResponseEntity.unprocessableEntity().build();
  }
}
