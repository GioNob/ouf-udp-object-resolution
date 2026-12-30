package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.stereotype.Component;

/** Exact historical publication resolution over the Gateway, including checksum validation. */
@Component @ConditionalOnProperty(name="ouf.udp.execution.enabled",havingValue="true")
@org.springframework.boot.context.properties.EnableConfigurationProperties(ReferenceBatchSettings.class)
public class PublishedRuntimeConfiguration {
  @Value("${ouf.udp.execution.csv-token-directory:}") String csvTokens="";
  /** How far the clock of the owner may be ahead of ours. The two modules can be on different machines. */
  @Value("${ouf.udp.execution.owner-clock-tolerance-ms:5000}") long ownerClockToleranceMs=5000;
  @org.springframework.beans.factory.annotation.Autowired(required=false) LotContract lotContract;
  private final ReferenceBatchSettings limits;
  private URI codelistGateway;

  @org.springframework.beans.factory.annotation.Autowired
  void configureCodelistGateway(@Value("#{${ouf.udp.codelist-v1-enabled:false} or ${ouf.udp.codelist-v2-enabled:false} or ${ouf.udp.codelist-v3-enabled:false}}") boolean enabled,
      @Value("${ouf.udp.codelist-gateway-url:}") String url){
    if(enabled)codelistGateway=parseGateway(url,"ouf.udp.codelist-gateway-url");
  }

  private static URI parseGateway(String url,String error){
    URI uri;
    try{uri=URI.create(url);}
    catch(IllegalArgumentException malformed){throw new IllegalArgumentException(error);}
    if(!("http".equals(uri.getScheme()) || "https".equals(uri.getScheme())) || uri.getHost()==null
        || uri.getUserInfo()!=null || uri.getQuery()!=null || uri.getFragment()!=null
        || !Set.of("","/").contains(uri.getPath()))throw new IllegalArgumentException(error);
    return uri;
  }
  private final GatewayReadPacing pacing = new GatewayReadPacing();
  @org.springframework.beans.factory.annotation.Autowired
  void persistReadDeadlines(ReadDeadlines store){pacing.persist(store,gateway.toString());}
  private final ObjectMapper json;private final URI gateway;private final Path token;private final String tenant;
  private SslBundles gatewayBundles;
  private HttpClient http;
  public PublishedRuntimeConfiguration(ObjectMapper json,@Value("${ouf.udp.execution.gateway-url}") String gateway,@Value("${ouf.udp.execution.token-file}") String token,@Value("${ouf.udp.lake.tenant-id}") String tenant, ReferenceBatchSettings limits){
    this.limits=limits;
    this.json=json;this.gateway=parseGateway(gateway,"UDP_GATEWAY_INVALID");this.token=Path.of(token);this.tenant=tenant;
    if(tenant.isBlank())throw new IllegalArgumentException("UDP_GATEWAY_INVALID");
  }

  @org.springframework.beans.factory.annotation.Autowired(required=false)
  void configureGatewayTls(SslBundles bundles){
    if(!bundles.getBundleNames().contains("ingresso"))return;
    gatewayBundles=bundles;
    bundles.addBundleUpdateHandler("ingresso", updated -> invalidateGatewayClient());
  }

  private synchronized void invalidateGatewayClient(){
    // Already submitted requests keep their client until completion.
    http=null;
  }

  synchronized HttpClient gatewayClient(){
    if(http==null){
      var builder=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).followRedirects(HttpClient.Redirect.NEVER);
      if(gatewayBundles!=null){
        try{builder.sslContext(gatewayBundles.getBundle("ingresso").createSslContext());}
        catch(IllegalStateException unavailable){throw PublicationAccessFailure.network();}
      }
      http=builder.build();
    }
    return http;
  }
  public Profiles resolve(String ref,String type){
    return resolve(ref,type,publication(ref),null);
  }
  Profiles resolveForSource(String ref,String type,String source){
    var envelope=publication(ref);
    if(!source.equals(envelope.get("sourceId")))throw new IllegalStateException("UDP_API_PUBLICATION_SOURCE_MISMATCH");
    return resolve(ref,type,envelope,null);
  }
  Profiles resolveActiveForSource(String ref,String type,String source){
    var envelope=read(exchange("/api/onboarding/v1/runtime/publications/"+escape(source)+"/active",null));
    if(!source.equals(envelope.get("sourceId")))throw invalid();
    return resolve(ref,type,envelope,null);
  }
  static OffsetDateTime publicationActivatedAt(Map<String,Object> bundle){
    if(!bundle.containsKey("activatedAt"))return null;
    try{return OffsetDateTime.parse(text(bundle,"activatedAt"));}
    catch(java.time.format.DateTimeParseException invalid){throw invalid();}
  }
  private Map<String,Object> publication(String ref){
    return read(exchange("/api/onboarding/v1/runtime/publications/resolve?bundleRef="+escape(ref),null));
  }
  private Map<String,Object> verifiedPublication(String ref,String type,Map<String,Object> envelope){
    var bundle=object(envelope,"bundle");var unsigned=new TreeMap<>(bundle);unsigned.remove("checksum");
    Object rawBindings=bundle.get("semanticReferenceBindings");
    if(rawBindings instanceof List<?> pins && pins.size()>limits.references())throw invalid();
    String hash=canonicalPublicationHash(json,unsigned);
    if(!tenant.equals(envelope.get("tenantId"))||!hash.equals(bundle.get("checksum"))||!hash.equals(envelope.get("checksum"))||!ref.equals(text(bundle,"bundleId")+":"+text(bundle,"bundleVersion")+":"+hash))throw invalid();
    var semantic=object(bundle,"semanticMapping");var source=object(semantic,"sourceType");
    if(!type.equals(source.get("typeCode"))||!text(source,"sourceId").equals(envelope.get("sourceId")))throw invalid();
    return bundle;
  }
  Map<String,Object> resolveProvenance(Map<String,Object> handoff){
    var refs=HandoffIntakeService.object(handoff,"contractRefs");
    var identity=HandoffIntakeService.object(handoff,"sourceIdentity");
    String ref=RowPropertyProvenance.publicationRef(handoff);
    String type=HandoffIntakeService.text(identity,"typeCode");
    Map<String,Object> bundle;
    try {
      bundle=verifiedPublication(ref,type,publication(ref));
      verifyExecutionRefs(bundle,refs);
    }catch(IllegalArgumentException invalid){
      throw RowPropertyProvenance.unverified();
    }
    return RowPropertyProvenance.verify(handoff,bundle);
  }

  static void verifyExecutionRefs(Map<String,Object> bundle,Map<String,Object> refs){
    var execution=object(object(object(bundle,"extractionProfile"),"runtime"),"execution");
    for(String key:List.of("sourceSchemaRef","semanticPublicationSetRef","adapterProfileRef"))
      if(!text(execution,key).equals(text(refs,key)))throw invalid();
    for(String key:List.of("mappingRefs","authorityPolicyRef","relationshipResolutionStrategyRefs"))
      if(!Objects.equals(execution.get(key),refs.get(key)))throw invalid();
  }
  private Profiles resolve(String ref,String type,Map<String,Object> envelope,Map<String,Object> refs){
    return resolve(ref,type,envelope,refs,null);
  }
  private Profiles resolve(String ref,String type,Map<String,Object> envelope,Map<String,Object> refs,JsonNode mappingBundle){
    var bundle=verifiedPublication(ref,type,envelope);
    Object rawBindings=bundle.get("semanticReferenceBindings");
    var semantic=object(bundle,"semanticMapping");var source=object(semantic,"sourceType");
    var profile=object(object(object(bundle,"extractionProfile"),"runtime"),"udp");
    boolean local=mappingBundle!=null && CsvLocalKey.present(mappingBundle);
    if(local){
      if(lotContract==null)throw new IllegalArgumentException("UDP_RESOLUTION_PROFILE_UNSUPPORTED");
      lotContract.verifyStoredMapping(mappingBundle);
      CsvLocalKey.publication(mappingBundle,json.valueToTree(bundle));
    }
    var resolutionDefinition=object(profile,"resolution");
    boolean governed=resolutionDefinition.containsKey("governedIdentity");
    if(governed&&!Set.of("strategyId","strategyVersion","policyRef","governedIdentity")
        .equals(resolutionDefinition.keySet()))throw new IllegalArgumentException("UDP_GOVERNED_IDENTITY_PROFILE_INVALID");
    if(!governed&&!Set.of("strategyId","strategyVersion","policyRef","canonicalType","canonicalKeyProperty","matchProperty","weighted")
        .containsAll(resolutionDefinition.keySet()))throw new IllegalArgumentException("UDP_RESOLUTION_PROFILE_UNSUPPORTED");
    UdpPorts.ResolutionProfile resolution=governed?null:json.convertValue(resolutionDefinition,UdpPorts.ResolutionProfile.class);
    var compositions=compositions(semantic);
    var rawMaterialization=object(profile,"materialization");
    if(mappingBundle!=null && "CSV".equals(mappingBundle.at("/source/mode").textValue()))
      csvMaterialization(json.valueToTree(rawMaterialization));
    if(!(rawMaterialization.get("properties") instanceof List<?> rawProperties))throw invalid();
    boolean structured=rawProperties.stream().map(PublishedValueTypes::object).map(p->text(p,"datatype"))
        .anyMatch(d->CanonicalValueType.absolute(d)&&!CanonicalValueType.BASE.containsKey(d));
    if(refs!=null)verifyExecutionRefs(bundle,refs);
    boolean embeddedDefinitions=rawBindings instanceof List<?> bindings
        && bindings.stream().anyMatch(b->b instanceof Map<?,?> pin && PublishedValueTypes.hasEmbeddedDefinition(pin));
    var types = mappingBundle!=null || refs!=null || structured || embeddedDefinitions
        ? verifyBindings(bundle,structured || mappingBundle!=null) : new PublishedValueTypes();
    if(mappingBundle!=null){
      if(CodelistValueVerifier.present(mappingBundle)){
        if(lotContract==null)throw invalid();
        lotContract.verifyStoredMapping(mappingBundle);
      }
      types.verifyLotMaps(mappingBundle,exchangeEnabled(mappingBundle));
    }
    var materialization=materialization(json,rawMaterialization,compositions,types,exchangeEnabled(mappingBundle)?mappingBundle:null);
    boolean keyless=mappingBundle!=null && CsvRowNumber.numbered(mappingBundle)
        && CsvLocalKey.sourceResolution(mappingBundle,json.valueToTree(resolutionDefinition));
    if(!local&&!keyless&&!governed&&java.util.stream.Stream.of(resolution.strategyId(),resolution.strategyVersion(),resolution.policyRef(),resolution.canonicalType(),
        resolution.canonicalKeyProperty(),resolution.matchProperty()).anyMatch(v->v==null||v.isBlank()))
      throw new IllegalArgumentException("UDP_RESOLUTION_PROFILE_UNSUPPORTED");
    if(materialization.properties().isEmpty())throw invalid();
    String canonicalClass=governed?text(object(resolutionDefinition,"governedIdentity"),"canonicalClass"):resolution.canonicalType();
    if(!(semantic.get("targetClasses") instanceof List<?> classes)||classes.stream().noneMatch(c->c instanceof Map<?,?> target&&canonicalClass.equals(target.get("classIri"))))throw invalid();
    IdentityCategory category=IdentityCategory.forClass(classes,canonicalClass);
    if(!governed)resolution=resolution.withCategory(category);
    var labels=new HashMap<String,String>();
    if(!(bundle.get("dataAccessPolicies") instanceof List<?> policies)||policies.isEmpty())throw invalid();
    for(Object p:policies){if(!(p instanceof Map<?,?> policy)||!Set.of("PROPERTY","RELATIONSHIP").contains(policy.get("scope")))throw invalid();labels.put(String.valueOf(policy.get("scope"))+":"+policy.get("target"),String.valueOf(policy.get("label")));}
    if(!(semantic.get("propertyMappings") instanceof List<?> mappings)||(mappings.isEmpty()&&compositions.isEmpty()))throw invalid();
    boolean shared=mappingBundle!=null && CsvColumnAccess.enabled(mappingBundle) && CsvColumnAccess.repeated(mappingBundle);
    if(shared && !local)CsvColumnAccess.verifyPublication(mappingBundle,json.valueToTree(bundle));
    var targets=new HashSet<String>();
    for(Object m:mappings){
      if(!(m instanceof Map<?,?> mapping))throw invalid();
      if(!targets.add(String.valueOf(mapping.get("targetPropertyIri"))) && !shared)throw invalid();
    }
    for(var entry:compositions.entrySet())if(!targets.add(entry.getKey()) ||
        !text(entry.getValue(),"dataAccessLabel").equals(labels.get("PROPERTY:"+entry.getKey())))throw invalid();
    for(var property:materialization.properties())if(!targets.remove(property.propertyIri())||!property.sourceField().equals(property.propertyIri())||!property.accessLabel().equals(labels.get("PROPERTY:"+property.propertyIri())))throw invalid();
    if(!targets.isEmpty())throw invalid();
    GovernedIdentityEngine.Policy identity=governed?PublishedIdentityPolicy.decode(json,resolutionDefinition,
        tenant,text(source,"sourceId"),canonicalClass,Set.copyOf(materialization.properties().stream()
            .map(UdpPorts.PropertyRule::propertyIri).toList()),category):null;
    if(identity!=null) validateComparators(identity,materialization);
    UdpPorts.SpatialProfile spatial=null;
    if(profile.containsKey("spatial")){
      spatial=json.convertValue(object(profile,"spatial"),UdpPorts.SpatialProfile.class);
      if(spatial.geometry()==null||spatial.policyRef()==null||spatial.policyRef().isBlank()||spatial.relationships()==null||!spatial.geometry().accessLabel().equals(labels.get("PROPERTY:"+spatial.geometry().sourceField())))throw invalid();
      // Spatial relationship policy binding is deferred to R2e; do not accept unbound edge labels.
      if(!spatial.relationships().isEmpty())throw invalid();
    }
    if(resolution!=null&&resolution.weighted()!=null){
      Set<String> mapped=materialization.properties().stream().map(UdpPorts.PropertyRule::propertyIri).collect(java.util.stream.Collectors.toSet());
      if(!mapped.containsAll(resolution.weighted().blockingProperties()))throw invalid();
      for(var signal:resolution.weighted().signals()){
        if(!mapped.contains(signal.property()))throw invalid();
        if(signal.spatial()&&(spatial==null||!signal.property().equals(spatial.geometry().sourceField())))throw invalid();
      }
      if(resolution.weighted().blockingDistanceMeters()!=null&&spatial==null)throw invalid();
    }
    UdpPorts.RelationshipProfile relationships=null;
    if(profile.containsKey("relationships")){
      relationships=json.convertValue(object(profile,"relationships"),UdpPorts.RelationshipProfile.class);
      if(relationships.policyRef()==null||relationships.policyRef().isBlank()||relationships.relationships().isEmpty()||relationships.relationships().size()>64)throw invalid();
      var execution=object(object(object(bundle,"extractionProfile"),"runtime"),"execution");
      if(!(execution.get("relationshipResolutionStrategyRefs") instanceof List<?> strategies)||strategies.isEmpty())throw invalid();
      if(!(bundle.get("relationshipMappings") instanceof List<?> declared))throw invalid();
      var unique=new HashSet<String>();
      for(var rule:relationships.relationships()){
        if(!unique.add(rule.relationIri())||!"CANONICAL_KEY".equals(rule.resolutionStrategy())||!"QUARANTINE_RELATION".equals(rule.onNoMatch())||rule.targetPropertyIri()==null||rule.targetPropertyIri().isBlank()||!Objects.equals(rule.accessLabel(),labels.get("RELATIONSHIP:"+rule.relationIri())))throw invalid();
        boolean bound=false;
        for(Object raw:declared){if(!(raw instanceof Map<?,?> d))throw invalid();
          var mapped=mappings.stream().filter(m->m instanceof Map<?,?> mm&&Objects.equals(mm.get("sourceField"),d.get("sourceField"))&&Objects.equals(mm.get("targetPropertyIri"),rule.sourceField())).findFirst();
          if(mapped.isPresent()&&Objects.equals(d.get("relationIri"),rule.relationIri())&&Objects.equals(d.get("targetClassIri"),rule.targetCanonicalType())&&d.get("resolution") instanceof Map<?,?> r&&Objects.equals(r.get("strategy"),rule.resolutionStrategy())&&Objects.equals(r.get("onNoMatch"),rule.onNoMatch())&&Objects.equals(r.get("targetKeyProperty"),rule.targetPropertyIri())&&"REVIEW_REQUIRED".equals(r.get("onMultipleMatches"))&&strategies.contains(d.get("mappingId")))bound=true;
        }
        if(!bound)throw invalid();
      }
    }
    return new Profiles(bundle,resolution,materialization,spatial,relationships,identity);
  }
  public HistoricalContractCatalog.Resolution resolveContracts(Map<String,Object> refs){
    String ref=text(refs,"bundleRef");
    var envelope=publication(ref);
    String type=text(object(object(object(envelope,"bundle"),"semanticMapping"),"sourceType"),"typeCode");
    var bundle=resolve(ref,type,envelope,refs).bundle();
    var resolved=new ArrayList<HistoricalContractCatalog.ResolvedRef>();
    resolved.add(new HistoricalContractCatalog.ResolvedRef("BUNDLE",ref,text(bundle,"bundleVersion"),text(bundle,"checksum")));
    return new HistoricalContractCatalog.Resolution(List.copyOf(resolved),List.of(),contractRefsHash(refs));
  }
  private PublishedValueTypes verifyBindings(Map<String,Object> bundle,boolean structured){
    var execution=object(object(object(bundle,"extractionProfile"),"runtime"),"execution");
    if (!(bundle.get("semanticReferenceBindings") instanceof List<?> bindings) || bindings.isEmpty()) throw invalid();
    String publication=text(execution,"semanticPublicationSetRef");
    if (bindings.stream().map(PublishedValueTypes::object).noneMatch(pin -> publication.equals(uuid(pin,"publicationSetId"))))
      throw invalid();
    return new SemanticReferenceBatch(this,json,limits,bindings,structured).verify();
  }
  static Map<String,Map<String,Object>> compositions(Map<String,Object> semantic){
    var result=new HashMap<String,Map<String,Object>>();
    if(!(semantic.getOrDefault("compositions",List.of()) instanceof List<?> items))throw invalid();
    for(Object raw:items){
      var composition=PublishedValueTypes.object(raw);
      if(result.putIfAbsent(text(composition,"targetPropertyIri"),composition)!=null)throw invalid();
    }
    return result;
  }
  static final class MissingBitemporal extends IllegalArgumentException {
    MissingBitemporal(){super("UDP_CSV_BITEMPORAL_PROPERTIES_REQUIRED");}
  }

  static void csvMaterialization(JsonNode materialization){
    var temporal=materialization.path("bitemporalProperties");
    if(!temporal.isArray() || !temporal.isEmpty())throw new MissingBitemporal();
    for(var rule:materialization.path("properties"))
      if(!CanonicalValueType.absolute(LotContract.str(rule,"datatype")))throw invalid();
  }

  static UdpPorts.MaterializationProfile materialization(ObjectMapper json,Map<String,Object> raw,
      Map<String,Map<String,Object>> compositions,PublishedValueTypes types){
    return materialization(json,raw,compositions,types,null);
  }
  private static UdpPorts.MaterializationProfile materialization(ObjectMapper json,Map<String,Object> raw,
      Map<String,Map<String,Object>> compositions,PublishedValueTypes types,JsonNode verifiedMapping){
    if(!(raw.get("properties") instanceof List<?> properties))throw invalid();
    var concepts=new HashSet<String>();
    if(verifiedMapping!=null)for(var leaf:verifiedMapping.path("include"))
      if(CodelistValueVerifier.controlled(leaf))concepts.add(LotContract.str(leaf.get("target"),"propertyIri"));
    var rules=new ArrayList<Map<String,Object>>();
    for(Object item:properties){
      var rule=new LinkedHashMap<>(PublishedValueTypes.object(item));
      if(rule.containsKey("valueType"))throw invalid(); // Only the registry verification path builds this shape.
      var composition=compositions.get(text(rule,"propertyIri"));
      String datatype=text(rule,"datatype");
      if(composition!=null)rule.put("valueType",types.composition(composition,datatype));
      else if("urn:ns:skos:Concept".equals(datatype) && concepts.contains(rule.get("propertyIri")))
        rule.put("valueType",CanonicalValueType.base("concept",false));
      else if(CanonicalValueType.absolute(datatype)&&!CanonicalValueType.BASE.containsKey(datatype))
        rule.put("valueType",types.pinned(datatype));
      else if("list".equals(datatype))throw CanonicalValueType.definitionError();
      rules.add(rule);
    }
    var projected=new LinkedHashMap<>(raw);projected.put("properties",rules);
    return json.convertValue(projected,UdpPorts.MaterializationProfile.class);
  }
  static void validateComparators(GovernedIdentityEngine.Policy policy,UdpPorts.MaterializationProfile materialization){
    var comparators=new HashMap<String,GovernedIdentityEngine.ComparatorKind>();
    for(var signal:policy.signals())comparators.put(signal.id(),signal.comparator());
    for(var rule:materialization.properties()){
      var type=rule.canonicalType();
      if(type==null || !comparators.containsKey(rule.propertyIri()))continue;
      var expected=rule.reconciliation()!=null&&"MULTI".equals(rule.reconciliation().cardinality())
          ?GovernedIdentityEngine.ComparatorKind.JSON_V1:type.comparator();
      if(comparators.get(rule.propertyIri())!=expected)throw new IllegalArgumentException("UDP_IDENTITY_DATATYPE_COMPARATOR_INVALID");
    }
  }
  private final ThreadLocal<Boolean> lotTransport=new ThreadLocal<>();
  private <T> T secureLot(URI endpoint,java.util.function.Supplier<T> read){
    if(endpoint==null || !"https".equals(endpoint.getScheme()))throw invalid();
    lotTransport.set(true);
    try{return read.get();}finally{lotTransport.remove();}
  }
  Profiles lotCandidate(JsonNode pinned,JsonNode publication){
    return secureLot(gateway,()->{
      var scope=pinned.get("scope");
      // RowPublication sends the native document. Reuse the historical checksum and scope checks.
      Map<String,Object> envelope=Map.of("tenantId",LotContract.str(scope,"tenant"),
          "sourceId",LotContract.str(scope,"sourceId"),"checksum",LotContract.str(publication,"checksum"),
          "bundle",LotIntake.map(publication));
      var profile=resolve(LotContract.str(scope,"bundleRef"),LotContract.str(scope,"typeCode"),
          envelope,null,pinned);
      verifyLotPins(pinned,profile.bundle());
      return profile;
    });
  }
  Profiles csvPublication(JsonNode pinned){
    if(!"CSV".equals(pinned.at("/source/mode").asText()))throw invalid();
    return secureLot(gateway,()->readLot(pinned,true));
  }
  Profiles lotPublication(JsonNode pinned){
    if(CsvLocalKey.present(pinned))throw invalid();
    return secureLot(gateway,()->readLot(pinned,false));
  }
  private Profiles readLot(JsonNode pinned,boolean csv){
    var scope=pinned.get("scope");
    String ref=LotContract.str(scope,"bundleRef"),type=LotContract.str(scope,"typeCode");
    String source=LotContract.str(scope,"sourceId");
    var exact=read(configuration("/api/onboarding/v1/runtime/publications/resolve?bundleRef="+escape(ref),csv));
    var historical=verifiedPublication(ref,type,exact);
    if(csv){
      if(!tenant.equals(LotContract.str(scope,"tenant")) || !source.equals(exact.get("sourceId"))
          || !LotContract.str(pinned,"onboardingVersionId").equals(exact.get("onboardingVersionId")))throw invalid();
      if("DISABLED".equals(exact.get("sourceStatus")))throw new IllegalArgumentException("UDP_LOT_REVOKED");
      if(!"ENABLED".equals(exact.get("sourceStatus")) && !"REGISTERED".equals(exact.get("sourceStatus")))
        throw PublicationAccessFailure.invalid();
    }
    var answer=configuration("/api/internal/v1/onboarding/mapping-bundles/resolve?bundleRef="+escape(ref),csv).body();
    JsonNode mapping;
    // An unreadable answer says nothing about the mapping. A readable but different one is definitive.
    try{mapping=LotContract.decode(answer);}
    catch(IllegalArgumentException unreadable){throw PublicationAccessFailure.invalid();}
    if(!pinned.equals(mapping) || !scope.get("bundleVersion").asText().equals(text(historical,"bundleVersion")))
      throw invalid();
    // The exact read of a list is granted only to its active version or to the approved one that will replace it.
    // Until UDP has loaded the new version the active one is the old: waiting for it would never end.
    var activeEnvelope=csv?exact:read(configuration("/api/onboarding/v1/runtime/publications/"+escape(source)+"/active",false));
    if(!source.equals(activeEnvelope.get("sourceId")))throw invalid();
    var active=resolve(ref,type,activeEnvelope,null,pinned);
    if(!historical.equals(active.bundle()))throw invalid();
    verifyLotPins(pinned,historical);
    return active;
  }
  private boolean exchangeEnabled(JsonNode mapping){
    return lotContract!=null && lotContract.codes!=null && lotContract.codes.active(mapping);
  }

  static void nativeVocabularies(JsonNode pinned,JsonNode nativeBundle){
    // Shared CSV mappings have already passed verifyPublication, including source order.
    // A local key closes the native mapping to three fields. The map stays pinned in the lot mapping.
    boolean local=CsvLocalKey.present(pinned);
    boolean shared=CsvColumnAccess.enabled(pinned) && CsvColumnAccess.repeated(pinned);
    for(var leaf:pinned.get("include"))if(CodelistValueVerifier.controlled(leaf)){
      int matches=0;
      for(var property:nativeBundle.at("/semanticMapping/propertyMappings")){
        if(!leaf.at("/target/propertyIri").equals(property.get("targetPropertyIri")))continue;
        if(shared && !leaf.get("field").equals(property.get("sourceField")))continue;
        if(!leaf.get("field").equals(property.get("sourceField")) || !leaf.get("reader").equals(property.get("transform"))
            || (!local || property.has("valueMapRef")) && !leaf.get("valueMapRef").equals(property.get("valueMapRef")))throw invalid();
        matches++;
      }
      if(matches!=1)throw invalid();
    }
  }

  private void verifyLotPins(JsonNode pinned,Map<String,Object> historical){
    JsonNode pins=json.valueToTree(historical.get("semanticReferenceBindings"));
    boolean controlled=exchangeEnabled(pinned) && CodelistValueVerifier.present(pinned);
    if(controlled){
      JsonNode nativeBundle=json.valueToTree(historical);
      if(CodelistV2.bundle(pinned))LotContract.check(CodelistV2.profile(pinned).equals(nativeBundle.at("/extensions/0").textValue()));
      LotCompatibility.negotiated(nativeBundle,true,CodelistV2.bundle(pinned));
      nativeVocabularies(pinned,nativeBundle);
    }
    for(var mappingPin:pinned.get("valueMaps")){
      int found=0;
      for(var pin:pins){
        if(!mappingPin.get("valueMapRef").equals(pin.get("valueMapRef")))continue;
        for(String key:List.of("revisionId","definitionSha256","targetVocabulary","definition"))
          if(!mappingPin.get(key).equals(pin.get(key)))throw invalid();
        found++;
      }
      if(found==0 && controlled && "INDEX_REF".equals(mappingPin.at("/definition/kind").asText()))continue;
      if(found!=1)throw invalid();
    }
  }
  private HttpResponse<byte[]> configuration(String path,boolean csv){
    return csv?exchange(path,null,"ouf.onboarding.configuration.read"):exchange(path,null);
  }

  /**
   * The end, on our clock, of an answer that lasts 30 seconds at most. An owner whose clock is a little ahead declares more:
   * it counts from the question, so a permission never lasts longer here than there.
   */
  static long ownerValidity(long declared,long asked,long now,long tolerance){
    if(declared-30000>now+Math.max(tolerance,0))throw PublicationAccessFailure.clock();
    return Math.min(declared,asked+30000);
  }

  byte[] ownerRead(String resource,JsonNode request){
    String scope=switch(resource){
      case "lot-runs" -> "ouf.onboarding.lot-run.read";
      case "lot-candidates" -> "ouf.onboarding.lot-candidate.read";
      default -> throw PublicationAccessFailure.invalid();
    };
    byte[] body=request.toString().getBytes(StandardCharsets.UTF_8);
    if(body.length>4096)throw PublicationAccessFailure.invalid();
    var response=exchange("/api/internal/v1/onboarding/"+resource+"/resolve",body,scope);
    if(response.statusCode()!=200 || !response.headers().firstValue("Content-Type").orElse("")
        .split(";",2)[0].strip().equalsIgnoreCase("application/json"))throw PublicationAccessFailure.invalid();
    return response.body();
  }

  JsonNode referenceDefinition(JsonNode spec){
    var query=LotContract.JSON.createObjectNode().put("definitionId",LotContract.str(spec,"definitionId"));
    query.set("version",spec.get("definitionVersion"));
    var response=exchange("/api/internal/v1/semantic/reference-definitions/read",
        query.toString().getBytes(StandardCharsets.UTF_8),"ouf.semantic.reference-definition.read");
    var reply=LotContract.decode(response.body());
    ReferenceWire.fields(reply,"definitionHash definition");
    ReferenceWire.need(spec.get("definitionHash").equals(reply.get("definitionHash")),422,ReferenceWire.INVALID);
    return reply.get("definition");
  }

  String csvCredential(String scope){
    if(!Set.of("ouf.onboarding.configuration.read","ouf.onboarding.lot-run.read",
        "ouf.onboarding.lot-candidate.read","ouf.semantic.reference-definition.read").contains(scope))throw PublicationAccessFailure.credential();
    // Without a usable token nothing was asked, so the owner has refused nothing: wait for the next one.
    if(csvTokens.isBlank())throw PublicationAccessFailure.credentialUnavailable(null);
    try{
      var file=Path.of(csvTokens).resolve(scope);
      if(!Files.isRegularFile(file) || Files.exists(token) && Files.isSameFile(file,token))
        throw PublicationAccessFailure.credentialUnavailable(null);
      try(var input=Files.newInputStream(file)){
        byte[] bytes=input.readNBytes(16385);
        String value=new String(bytes,StandardCharsets.US_ASCII).strip();
        if(bytes.length>16384 || !value.matches("[!-~]+"))throw PublicationAccessFailure.credentialUnavailable(null);
        return value;
      }
    }catch(java.io.IOException | InvalidPathException failure){throw PublicationAccessFailure.credentialUnavailable(null);}
  }

  private CodelistRetry.Cause credentialCause(){
    return new CodelistRetry.Cause(LotContract.hash(List.of(gateway.toString(),tenant,token.toString())),"READ_CREDENTIAL");
  }

  private String gatewayCredential(){
    if(token.toString().isBlank())throw PublicationAccessFailure.credential();
    String value;
    try{value=Files.readString(token).strip();}
    catch(java.nio.charset.CharacterCodingException malformed){throw PublicationAccessFailure.credential();}
    catch(java.io.IOException | SecurityException unavailable){
      throw PublicationAccessFailure.credentialUnavailable(credentialCause());
    }
    if(value.isEmpty())throw PublicationAccessFailure.credentialUnavailable(credentialCause());
    if(value.length()>16384 || !value.matches("[!-~]+"))throw PublicationAccessFailure.credential();
    return value;
  }

  void probeCredential(CodelistRetry.Cause cause){
    LotContract.check(credentialCause().equals(cause));
    gatewayCredential();
  }

  void probePublication(String ref,String type,String source){
    var envelope=publication(ref);
    if(!source.equals(envelope.get("sourceId")))throw invalid();
    verifiedPublication(ref,type,envelope);
  }
  void probeReference(CodelistRetry.Cause cause){SemanticReferenceBatch.probe(this,cause);}

  String codelistRouteId(String path){return LotContract.hash(List.of(codelistGateway.toString(),path));}
  String routeId(String path){return LotContract.hash(List.of(gateway.toString(),path));}

  String codelistCredential(CodelistExchange route){
    // Same credential directory as the other single-scope owner reads.
    // Never substitute the general gateway token when a scoped file is absent.
    if(csvTokens.isBlank())throw PublicationAccessFailure.credential();
    var file=Path.of(csvTokens).resolve(route.scope());
    try(var input=Files.newInputStream(file)){
      var bytes=input.readNBytes(16385);
      var value=new String(bytes,StandardCharsets.US_ASCII).strip();
      if(value.isEmpty())throw PublicationAccessFailure.network();
      if(bytes.length>16384 || !value.matches("[!-~]+") || Files.exists(token) && Files.isSameFile(file,token))
        throw PublicationAccessFailure.credential();
      return value;
    }catch(java.io.IOException unavailable){throw PublicationAccessFailure.network();}
  }

  JsonNode codelist(CodelistExchange route,JsonNode request){
    return secureLot(codelistGateway,()->{
      var response=exchange(route.path(),route.request(request),null,route,route.limit(true,request),CodelistV2.extension(request));
      return route.receive(request,response.statusCode(),response.headers(),response.body(),GatewayReadPacing.now());
    });
  }

  HttpResponse<byte[]> exchange(String path,byte[] body){
    return exchange(path,body,null);
  }
  private HttpResponse<byte[]> exchange(String path,byte[] body,String csvScope){
    return exchange(path,body,csvScope,null,0,false);
  }
  private HttpResponse<byte[]> exchange(String path,byte[] body,String csvScope,CodelistExchange codes,int responseLimit,boolean v2){
    boolean csv=csvScope!=null;
    if(csv && !"https".equals(gateway.getScheme()))throw PublicationAccessFailure.invalid();
    boolean publication=path.startsWith("/api/onboarding/") || path.startsWith("/api/internal/v1/onboarding/");
    boolean legacy=!publication && body==null;
    var route=csv ? (body==null ? GatewayReadPacing.Route.CSV_CONFIGURATION : GatewayReadPacing.Route.CSV_OWNER)
        : publication ? GatewayReadPacing.Route.PUBLICATION : legacy ? GatewayReadPacing.Route.LEGACY : GatewayReadPacing.Route.BATCH;
    pacing.before(route,legacy ? limits.fallbackIntervalMs() : limits.gatewayIntervalMs());

    String credential=codes!=null?codelistCredential(codes):csv?csvCredential(csvScope):gatewayCredential();
    URI endpoint=codes==null ? gateway : codelistGateway;
    var builder=HttpRequest.newBuilder(endpoint.resolve(path)).timeout(OwnerDeadline.limit(4))
        .header("Authorization","Bearer "+credential);
    var request=body==null ? builder.GET().build() : builder.header("Content-Type","application/json")
        .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
    GatewayReadPacing.beforeSend();
    var pending=gatewayClient().sendAsync(request,info->codes!=null && (info.statusCode()==200 || info.statusCode()==202)
        ? new LimitedResponse(responseLimit,v2 && info.statusCode()==200) : info.statusCode()==200 || (csv && info.statusCode()/100!=5)
        ? new LimitedResponse("ouf.semantic.reference-definition.read".equals(csvScope) ? 2*1024*1024 : csv && (body!=null || info.statusCode()!=200) ? 8192 : publication ? limits.bundleBytes() : 2*1024*1024)
        : HttpResponse.BodySubscribers.replacing(new byte[0]));
    HttpResponse<byte[]> response;
    try{response=pending.get(OwnerDeadline.nanos(5),TimeUnit.NANOSECONDS);}
    catch(PublicationAccessFailure expired){pending.cancel(true);throw expired;}
    catch(TimeoutException failure){pending.cancel(true);throw PublicationAccessFailure.network();}
    catch(InterruptedException failure){pending.cancel(true);Thread.currentThread().interrupt();throw PublicationAccessFailure.network();}
    catch(ExecutionException failure){
      pending.cancel(true);Throwable cause=failure.getCause();
      for(Throwable item=cause;item!=null;item=item.getCause()){
        if(item instanceof javax.net.ssl.SSLException)throw PublicationAccessFailure.network();
        if(item instanceof CodelistV2.Limit limit)throw limit;
        if(item instanceof PublicationAccessFailure classified)throw classified;
      }
      // No owner verdict, whatever went wrong on the way. These reads can always be repeated.
      if(csv || codes!=null || cause instanceof java.io.IOException)throw PublicationAccessFailure.network();
      throw PublicationAccessFailure.invalid();
    }
    if(csv || Boolean.TRUE.equals(lotTransport.get())){
      // Our own certificate is missing or expired: the answer is not used, neither as a permission nor as a refusal.
      var certs=response.sslSession().orElseThrow(PublicationAccessFailure::network).getLocalCertificates();
      if(certs==null || certs.length==0 || !(certs[0] instanceof java.security.cert.X509Certificate client))
        throw PublicationAccessFailure.network();
      try{client.checkValidity();}catch(java.security.cert.CertificateException expired){throw PublicationAccessFailure.network();}
    }
    var now=GatewayReadPacing.now();
    if(codes!=null){
      try{pacing.observe(route,response.headers(),now,null);}
      catch(PublicationAccessFailure malformedQuota){
        // Optional gateway counters cannot override the owner's status or Retry-After.
      }
      return response;
    }
    var delays=response.headers().allValues("Retry-After");
    String retryAfter=delays.size()==1?delays.getFirst():null;
    boolean throttled=response.statusCode()==429 || response.statusCode()==503
        || retryAfter!=null && (response.statusCode()/100==5 || response.statusCode()==408 || response.statusCode()==425);
    java.time.Instant admission;
    try{
      admission=throttled ? pacing.deferral(route,response.headers(),retryAfter,now)
          : pacing.observe(route,response.headers(),now,null);
    }catch(PublicationAccessFailure malformed){
      // A counter that cannot be read says nothing about the permission.
      if(malformed.retryNotBefore()!=null || !csv && response.statusCode()/100!=5 && !throttled)throw malformed;
      admission=null;
    }
    if(csv && response.statusCode()==401)throw PublicationAccessFailure.credentialUnavailable(null);
    if(csv && response.statusCode()!=200)
      throw PublicationAccessFailure.status(response.statusCode(),retryAfter,now,admission);
    if (response.statusCode()!=200 && !(body!=null && Set.of(404,405,413).contains(response.statusCode()))
        && !(legacy && Set.of(404,410).contains(response.statusCode()))) {
      // The owner's admission floor applies to both interactive and durable retries.
      throw PublicationAccessFailure.status(response.statusCode(),retryAfter,now,admission);
    }
    return response;
  }
  @org.springframework.beans.factory.annotation.Autowired
  void configureGatewayRetry(@Value("${ouf.udp.gateway-retry.max-delay-ms:60000}") long maxDelayMs,
      @Value("${ouf.udp.gateway-retry.jitter-ms:1000}") long jitterMs) {
    pacing.configure(maxDelayMs,jitterMs);
  }
  GatewayReadPacing pacing(){return pacing;}
  @SuppressWarnings("unchecked") Map<String,Object> read(HttpResponse<byte[]> response){
    try{
      Map<String,Object> result=json.readerFor(Map.class)
          .with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
          .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .readValue(response.body());
      if(result==null)throw PublicationAccessFailure.invalid();
      return result;
    }
    catch(java.io.IOException failure){throw PublicationAccessFailure.invalid();}
  }
  private String contractRefsHash(Map<String,Object> refs){try{return sha256(json.copy().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS,true).writeValueAsBytes(refs));}catch(Exception e){throw invalid();}}
  static String canonicalPublicationHash(ObjectMapper json,Object value){
    // Onboarding and the Registry encode compact JSON as UTF-8, including supplementary characters.
    try{return sha256(json.writer(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).without(SerializationFeature.INDENT_OUTPUT)
        .writeValueAsString(value).getBytes(StandardCharsets.UTF_8));}catch(Exception e){throw invalid();}
  }
  private static String sha256(byte[] bytes)throws java.security.NoSuchAlgorithmException{
    return "sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
  }
  @SuppressWarnings("unchecked") static Map<String,Object> object(Map<String,Object> parent,String key){if(!(parent.get(key) instanceof Map<?,?> value))throw invalid();return (Map<String,Object>)value;}
  static String text(Map<String,Object> parent,String key){if(!(parent.get(key) instanceof String value)||value.isBlank())throw invalid();return value;}
  static String uuid(Map<String,Object> binding,String field){
    try{
      String value=text(binding,field);
      String canonical=UUID.fromString(value).toString();
      if(!canonical.equalsIgnoreCase(value))throw invalid();
      return canonical;
    }catch(IllegalArgumentException failure){throw invalid();}
  }
  private static String escape(String value){return URLEncoder.encode(value,StandardCharsets.UTF_8);}
  static IllegalArgumentException invalid(){return new IllegalArgumentException("UDP_PINNED_PROFILE_INVALID");}
  public record Profiles(Map<String,Object> bundle,UdpPorts.ResolutionProfile resolution,UdpPorts.MaterializationProfile materialization,UdpPorts.SpatialProfile spatial,UdpPorts.RelationshipProfile relationships,GovernedIdentityEngine.Policy identity){
    public Profiles(Map<String,Object> bundle,UdpPorts.ResolutionProfile resolution,UdpPorts.MaterializationProfile materialization,UdpPorts.SpatialProfile spatial){this(bundle,resolution,materialization,spatial,null,null);}
    public Profiles(Map<String,Object> bundle,UdpPorts.ResolutionProfile resolution,UdpPorts.MaterializationProfile materialization,UdpPorts.SpatialProfile spatial,UdpPorts.RelationshipProfile relationships){this(bundle,resolution,materialization,spatial,relationships,null);}
    public String canonicalType(){return identity==null?resolution.canonicalType():identity.canonicalClass();}
  }
  private static final class LimitedResponse implements HttpResponse.BodySubscriber<byte[]>{
    private final int limit;
    private final boolean v2;
    LimitedResponse(int limit){this(limit,false);}
    LimitedResponse(int limit,boolean v2){this.limit=limit;this.v2=v2;}
    private final CompletableFuture<byte[]> result=new CompletableFuture<>();private final java.io.ByteArrayOutputStream bytes=new java.io.ByteArrayOutputStream();private java.util.concurrent.Flow.Subscription subscription;
    public CompletionStage<byte[]> getBody(){return result;}public void onSubscribe(java.util.concurrent.Flow.Subscription s){subscription=s;s.request(1);}
    public void onNext(List<java.nio.ByteBuffer> buffers){for(var b:buffers){if(b.remaining()>limit-bytes.size()){result.completeExceptionally(v2?new CodelistV2.Limit():PublicationAccessFailure.invalid());subscription.cancel();return;}byte[] chunk=new byte[b.remaining()];b.get(chunk);bytes.writeBytes(chunk);}subscription.request(1);}
    public void onError(Throwable e){result.completeExceptionally(e);}public void onComplete(){result.complete(bytes.toByteArray());}
  }
}
