package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name={"ouf.udp.codelist-v1-enabled","ouf.udp.deferred-visibility.enabled"},havingValue="true")
final class ConceptLabels {
  private static final org.slf4j.Logger log=org.slf4j.LoggerFactory.getLogger(ConceptLabels.class);
  private final JdbcClient db;
  private final CodelistIndexCache cache;
  private record Rule(String tenant,String source,String bundle,String node,String property){}
  // Only immutable references. The existing bounded verifier cache owns all index data.
  private final Map<Rule,String> keys=Collections.synchronizedMap(new LinkedHashMap<>(32,.75f,true){
    protected boolean removeEldestEntry(Map.Entry<Rule,String> entry){return size()>32;}
  });

  ConceptLabels(JdbcClient db,CodelistIndexCache cache){this.db=db;this.cache=cache;}

  private CodelistValueVerifier reader(Rule rule){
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
    for(var leaf:bundle.path("include")){
      if(!CodelistValueVerifier.controlled(leaf) || !rule.node().equals(leaf.at("/target/node").asText())
          || !rule.property().equals(leaf.at("/target/propertyIri").asText()))continue;
      var descriptor=index(bundle.get("valueMaps"),"valueMapRef").get(str(leaf,"valueMapRef"));
      CodelistValueVerifier reader;
      try{reader=cache.load(bundle,leaf,descriptor);}
      catch(RuntimeException unavailable){
        // A label is only a courtesy. The canonical concept stays readable without its index.
        log.warn("concept labels unavailable property={}",rule.property(),unavailable);
        return null;
      }
      keys.put(rule,CodelistIndexCache.key(bundle,leaf,descriptor));
      return reader;
    }
    return null;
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
