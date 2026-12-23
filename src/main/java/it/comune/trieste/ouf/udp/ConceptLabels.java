package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import java.util.*;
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
    var result=db.sql("""
        select bundle::text from ouf_udp.lot_profile
        where tenant_id=:t and source_id=:s and bundle_ref=:b
        """).param("t",rule.tenant()).param("s",rule.source()).param("b",rule.bundle())
        .query(String.class).optional();
    if(result.isEmpty())return null;
    var bundle=read(result.get());
    if(!cache.active(bundle))return null;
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

  boolean v2(){return cache.supportsV2();}

  static boolean readable(ServingAuthorizationContext auth,UUID object,String property,String label,
                          Map<String,String> scope,java.util.function.Predicate<String> canRead){
    return "HUMAN".equals(auth.principalType()) && canRead.test(scope.get("propertyIri"))
        && auth.permits(property==null?"lineage.object.read":"lineage.property.read","object",object,label,scope)
        && auth.permits("lineage.raw.read","object",object,label,scope);
  }

  // Only current, authorized, still pending occurrences. Never project sibling fields.
  void pending(List<Map<String,Object>> out,UUID object,String property,ServingAuthorizationContext auth,
               String visible,java.util.function.Predicate<String> canRead){
    if(!v2() || !"HUMAN".equals(auth.principalType()) || out.size()>=200)return;
    var rows=db.sql("""
        select s.iri,s.field,s.source_id,s.handoff_id,leaf.value->>'dataAccessLabel' access_label
        from ouf_udp.codelist_current s join ouf_udp.lot_authorized a using(bundle_ref)
        cross join lateral jsonb_array_elements(a.bundle->'include') leaf
        where s.tenant_id=:t and s.urban_id=:id and s.visible_hash is not distinct from cast(:visible as text)
          and s.proof->>'contract'='ouf.codelist.value.v2' and leaf.value->>'field'=s.field
          and leaf.value#>>'{target,propertyIri}'=s.iri
          and (cast(:property as text) is null or s.iri=:property)
        order by s.iri,s.handoff_id limit :limit
        """).param("t",auth.tenantId()).param("id",object).param("visible",visible,java.sql.Types.VARCHAR)
        .param("property",property,java.sql.Types.VARCHAR).param("limit",200-out.size()).query().listOfRows();
    for(var row:rows){
      String iri=(String)row.get("iri"),label=(String)row.get("access_label");
      var scope=Map.of("propertyIri",iri,"sourceRef",(String)row.get("source_id"));
      if(!readable(auth,object,property,label,scope,canRead))continue;
      var original=db.sql("""
          select cell.value->>'original' from ouf_udp.codelist_current s
          cross join lateral jsonb_array_elements(s.context->'originals') cell
          where s.tenant_id=:t and s.urban_id=:id and s.handoff_id=:h and s.iri=:property
            and s.visible_hash is not distinct from cast(:visible as text) and cell.value->>'field'=s.field
          """).param("t",auth.tenantId()).param("id",object).param("h",row.get("handoff_id"))
          .param("property",iri).param("visible",visible,java.sql.Types.VARCHAR).query(String.class).optional();
      original.ifPresent(value->out.add(Map.of("propertyIri",iri,"handoffRef",row.get("handoff_id"),"original",value)));
    }
  }

  void add(Map<String,Object> labels,Map<String,Object> row,String tenant,String node,String property,Object value){
    if(!(value instanceof String iri) || node==null)return;
    String bundle=(String)row.get("bundle_ref");
    if(bundle==null)return;
    var reader=reader(new Rule(tenant,row.get("_policy_source").toString(),bundle,node,property));
    if(reader==null)return;
    var label=reader.preferred(iri);
    if(label!=null)labels.put(property,label);
  }
}
