package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import java.util.function.Function;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
@org.springframework.boot.autoconfigure.condition.ConditionalOnExpression(
    "${ouf.udp.codelist-v1-enabled:false} or ${ouf.udp.codelist-v2-enabled:false} or ${ouf.udp.codelist-v3-enabled:false}")
final class ConceptLabels {
  private static final org.slf4j.Logger log=org.slf4j.LoggerFactory.getLogger(ConceptLabels.class);
  private final JdbcClient db;
  private final CodelistIndexCache cache;
  private record Rule(String tenant,String source,String bundle,String node,String property){}
  private record Bundle(String tenant,String source,String ref){}
  private record Property(String node,String iri){}
  private record Reference(String digest,String key){}
  private final Map<Bundle,Map<Property,Reference>> editions=Collections.synchronizedMap(new LinkedHashMap<>(32,.75f,true){
    protected boolean removeEldestEntry(Map.Entry<Bundle,Map<Property,Reference>> entry){return size()>32;}
  });
  // Only immutable references. The existing bounded verifier cache owns all index data.
  private final Map<Rule,String> keys=Collections.synchronizedMap(new LinkedHashMap<>(32,.75f,true){
    protected boolean removeEldestEntry(Map.Entry<Rule,String> entry){return size()>32;}
  });

  ConceptLabels(JdbcClient db,CodelistIndexCache cache){this.db=db;this.cache=cache;}

  private CodelistValueVerifier reader(Rule rule){
    var bundleKey=new Bundle(rule.tenant(),rule.source(),rule.bundle());
    var property=new Property(rule.node(),rule.property());
    var edition=v2()?editions.get(bundleKey):null;
    if(edition!=null){
      var ref=edition.get(property);
      if(ref==null)return null;
      var reader=cache.v2.cached(ref.digest(),ref.key());
      if(reader!=null)return reader;
    }
    var key=keys.get(rule);
    var cached=key==null?null:cache.cached(key);
    if(cached!=null)return cached;
    var bundle=bundle(rule.tenant(),rule.source(),rule.bundle());
    if(bundle==null)return null;
    if(CodelistV2.bundle(bundle)){
      var refs=new HashMap<Property,Reference>();
      var descriptors=index(bundle.get("valueMaps"),"valueMapRef");
      CodelistValueVerifier selected=null;
      for(var leaf:bundle.get("include"))if(CodelistV2.leaf(leaf)){
        var target=leaf.get("target");
        var slot=new Property(str(target,"node"),str(target,"propertyIri"));
        var descriptor=descriptors.get(str(leaf,"valueMapRef"));
        refs.put(slot,new Reference(str(leaf.at("/codelist/rule"),"indexHash"),CodelistIndexCache.key(bundle,leaf,descriptor)));
        try{
          var loaded=cache.load(bundle,leaf,descriptor);
          if(property.equals(slot))selected=loaded;
        }catch(RuntimeException unavailable){
          log.warn("UDP_CODELIST_LABEL_UNAVAILABLE");
        }
      }
      editions.put(bundleKey,Map.copyOf(refs));
      return selected;
    }
    for(var leaf:bundle.path("include")){
      if(!CodelistValueVerifier.controlled(leaf) || !rule.node().equals(leaf.at("/target/node").asText())
          || !rule.property().equals(leaf.at("/target/propertyIri").asText()))continue;
      var descriptor=index(bundle.get("valueMaps"),"valueMapRef").get(str(leaf,"valueMapRef"));
      CodelistValueVerifier reader;
      try{reader=cache.load(bundle,leaf,descriptor);}
      catch(RuntimeException unavailable){
        // A label is only a courtesy. The canonical concept stays readable without its index.
        log.warn("UDP_CODELIST_LABEL_UNAVAILABLE");
        return null;
      }
      keys.put(rule,CodelistIndexCache.key(bundle,leaf,descriptor));
      return reader;
    }
    return null;
  }

  private JsonNode bundle(String tenant,String source,String ref){
    var result=db.sql("""
        select bundle::text from ouf_udp.lot_profile
        where tenant_id=:t and source_id=:s and bundle_ref=:b
        """).param("t",tenant).param("s",source).param("b",ref)
        .query(String.class).optional();
    if(result.isEmpty())return null;
    var bundle=read(result.get());
    return cache.active(bundle)?bundle:null;
  }

  private static final Comparator<JsonNode> OFFICIAL=Comparator
      .<JsonNode>comparingInt(label->"PREF".equals(label.path("kind").asText())?0:1)
      .thenComparingInt(label->{
        String language=label.path("language").asText("").toLowerCase(Locale.ROOT);
        return language.equals("it")?0:language.startsWith("it-")?1:language.isEmpty()?2:3;
      }).thenComparing(label->label.path("language").asText(""))
      .thenComparing(ConceptLabels::text);

  private static String text(JsonNode label){
    return label.path(label.has("value")?"value":"text").asText();
  }

  // A name outside the closed page contract is never cut or repaired: the next candidate wins.
  private static boolean presentable(JsonNode label){
    String text=text(label);
    var language=label.path("language");
    return !text.isBlank() && text.codePointCount(0,text.length())<=512
        && text.chars().noneMatch(Character::isISOControl)
        && (language.isNull() || language.asText().length()<=64
            && language.asText().matches("[A-Za-z]{1,8}(-[A-Za-z0-9]{1,8})*"));
  }

  /** Single deterministic choice: preferred names first, then Italian, undeclared, any other language. */
  static Optional<JsonNode> official(JsonNode concept){
    var labels=new ArrayList<JsonNode>();
    for(var label:concept.path("labels"))if(presentable(label))labels.add(label);
    return labels.stream().min(OFFICIAL);
  }

  private Function<String,JsonNode> vocabulary(JsonNode bundle,JsonNode leaf){
    try{
      if(CodelistV2.leaf(leaf)){
        String digest=str(leaf.at("/codelist/rule"),"indexHash");
        cache.v2.ready(digest);
        return iri->cache.v2.lend(digest,index->{
          var concept=index.concept(iri);
          return concept==null?null:concept.data();
        });
      }
      var descriptor=index(bundle.get("valueMaps"),"valueMapRef").get(str(leaf,"valueMapRef"));
      return cache.load(bundle,leaf,descriptor)::concept;
    }catch(RuntimeException unavailable){
      log.warn("UDP_CODELIST_LABEL_UNAVAILABLE");
      return iri->null;
    }
  }

  /** Completes a finished page outside its transaction. The page only holds readable values, while the
   * approved bundle and its index are immutable. Without them, or without room, the page stays as it is. */
  void publishedNames(JsonNode page,String tenant,String source){
    try{
      var bundle=bundle(tenant,source,str(page,"publicationRef"));
      if(bundle==null)return;
      var leaves=new HashMap<Property,JsonNode>();
      for(var leaf:bundle.path("include"))if(CodelistValueVerifier.controlled(leaf))
        leaves.put(new Property(str(leaf.get("target"),"node"),str(leaf.get("target"),"propertyIri")),leaf);
      if(leaves.isEmpty())return;
      var objects=new ArrayList<JsonNode>();
      for(var item:page.path("items")){
        objects.add(item);
        for(var group:item.path("groups"))group.path("objects").forEach(objects::add);
      }
      var vocabularies=new HashMap<String,Function<String,JsonNode>>();
      var found=new IdentityHashMap<ObjectNode,ArrayNode>();
      long bytes=0;
      for(var object:objects)for(var property:object.path("properties")){
        var leaf=leaves.get(new Property(str(property,"node"),str(property,"propertyIri")));
        if(leaf==null)continue;
        var rule=leaf.at("/codelist/rule");
        String digest=str(CodelistV2.leaf(leaf)?rule:rule.get("vocabulary"),"indexHash");
        var labels=names(property.get("value"),vocabularies.computeIfAbsent(digest,key->vocabulary(bundle,leaf)));
        if(labels.isEmpty())continue;
        found.put((ObjectNode)property,labels);
        bytes+=LotServing.jsonBytes(labels)+",\"labels\":".length();
      }
      if(found.isEmpty() || LotServing.jsonBytes(page)+bytes>LotServing.PAGE_BYTES)return;
      found.forEach((property,labels)->property.set("labels",labels));
    }catch(RuntimeException unavailable){
      log.warn("UDP_CODELIST_LABEL_UNAVAILABLE");
    }
  }

  private static ArrayNode names(JsonNode value,Function<String,JsonNode> vocabulary){
    var labels=JSON.createArrayNode();
    var seen=new HashSet<String>();
    for(var item:value.isArray()?value:List.of(value)){
      if(!item.isTextual() || !seen.add(item.textValue()))continue;
      var concept=vocabulary.apply(item.textValue());
      if(concept==null)continue;
      official(concept).ifPresent(name->labels.addObject().put("value",item.textValue())
          .put("label",text(name)).set("language",name.get("language")));
    }
    return labels;
  }

  boolean v2(){return cache.supportsV2();}

  static boolean readable(ServingAuthorizationContext auth,UUID object,String property,String label,
                          Map<String,String> scope,java.util.function.Predicate<String> canRead){
    return "HUMAN".equals(auth.principalType()) && canRead.test(scope.get("propertyIri"))
        && auth.permits(property==null?"lineage.object.read":"lineage.property.read","object",object,label,scope)
        && auth.permits("lineage.raw.read","object",object,label,scope);
  }

  // Only current, authorized, still pending occurrences. Never project sibling fields.
  boolean pending(List<Map<String,Object>> out,UUID object,String property,ServingAuthorizationContext auth,
                  String visible,java.util.function.Predicate<String> canRead){
    return pending(out,object,property,auth,visible,canRead,0,PageCursor.LOCAL,
        PageCursor.scope(auth,"pending",object,property,visible)).truncated();
  }

  GovernedServingService.Lineage pending(List<Map<String,Object>> out,UUID object,String property,ServingAuthorizationContext auth,
               String visible,java.util.function.Predicate<String> canRead,int offset,PageCursor cursors,String binding){
    if(!v2() || !"HUMAN".equals(auth.principalType()))return new GovernedServingService.Lineage(out,false);
    int remaining=200-out.size();
    // Two questions with an index each: "is not distinct from" would use none.
    String generation=visible==null?"s.visible_hash is null and cast(:visible as text) is null":"s.visible_hash=:visible";
    var page=AuthorizedPage.<Map<String,Object>>bounded(remaining,offset,(skip,count)->db.sql("""
        select s.iri,s.field,s.source_id,s.handoff_id,cell.value->>'original' as original,
          ouf_udp.original_label(leaf.value->>'dataAccessLabel',s.iri,v.columns) access_label
        from ouf_udp.codelist_current s join ouf_udp.lot_authorized a using(bundle_ref)
        left join ouf_udp.publication_visibility_current v on v.partition_id=s.partition_id
        cross join lateral jsonb_array_elements(a.bundle->'include') leaf
        cross join lateral jsonb_array_elements(s.context->'originals') cell
        where s.tenant_id=:t and s.urban_id=:id and %s and cell.value->>'field'=s.field
          and s.proof->>'contract'='ouf.codelist.value.v2' and leaf.value->>'field'=s.field
          and leaf.value#>>'{target,propertyIri}'=s.iri
          and (cast(:property as text) is null or s.iri=:property)
        order by s.iri,s.handoff_id,s.field limit :limit offset :skip
        """.formatted(generation)).param("t",auth.tenantId()).param("id",object).param("visible",visible,java.sql.Types.VARCHAR)
        .param("property",property,java.sql.Types.VARCHAR).param("limit",count).param("skip",skip).query().listOfRows(),
        block->row->{
          var scope=Map.of("propertyIri",(String)row.get("iri"),"sourceRef",(String)row.get("source_id"));
          return row.get("original")!=null && readable(auth,object,property,(String)row.get("access_label"),scope,canRead);
        });
    for(var row:page.items())out.add(Map.of("propertyIri",row.get("iri"),"handoffRef",row.get("handoff_id"),"original",row.get("original")));
    // Negative positions distinguish pending originals from the preceding contribution stream.
    return new GovernedServingService.Lineage(out,page.more(),page.partial()?cursors.encode(binding,-page.next().longValue()):null);
  }

  void add(Map<String,Object> labels,Map<String,Object> row,String tenant,String node,String property,Object value){
    if(!(value instanceof String iri) || node==null)return;
    String bundle=(String)row.get("bundle_ref");
    if(bundle==null)return;
    var reader=reader(new Rule(tenant,row.get("_policy_source").toString(),bundle,node,property));
    if(reader==null)return;
    try{
      var label=reader.preferred(iri);
      if(label!=null)labels.put(property,label);
    }catch(RuntimeException unavailable){
      log.warn("UDP_CODELIST_LABEL_UNAVAILABLE");
    }
  }
}
