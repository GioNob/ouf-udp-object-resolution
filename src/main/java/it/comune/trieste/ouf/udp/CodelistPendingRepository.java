package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
final class CodelistPendingRepository {
  private final JdbcClient db;
  private final String secret;
  CodelistPendingRepository(JdbcClient db,@Value("${ouf.udp.codelist-identity-key:}") String secret){
    this.db=db;
    this.secret=secret;
  }

  String protect(Object identity){
    try{
      var key=Base64.getDecoder().decode(secret);
      check(key.length>=32);
      var mac=javax.crypto.Mac.getInstance("HmacSHA256");
      mac.init(new javax.crypto.spec.SecretKeySpec(key,"HmacSHA256"));
      return HexFormat.of().formatHex(mac.doFinal(hash(identity).getBytes(java.nio.charset.StandardCharsets.US_ASCII)));
    }catch(java.security.GeneralSecurityException e){throw invalid();}
  }

  void promote(JsonNode b,String partition,String visible,List<LotGraph.Contribution> items){
    db.sql("""
        update ouf_udp.codelist_pending_occurrence o set status='SUPERSEDED',version=version+1
        from ouf_udp.codelist_property_state s where o.property_id=s.id and o.status='OPEN'
          and s.partition_id=:p and s.visible_hash<>:visible
        """).param("p",partition).param("visible",visible).update();
    if(CodelistValueVerifier.present(b))save(b,partition,visible,items);
  }

  static CodelistRetry.Cause authority(JsonNode bundle){
    return new CodelistRetry.Cause(hash(bundle),"CHECK_AUTHORITY");
  }

  static void authorize(JdbcClient db,JsonNode bundle){
    var scope=bundle.get("scope");
    if(!db.sql("""
        select exists(select from ouf_udp.lot_authorized where bundle_ref=:r
          and tenant_id=:t and source_id=:s and bundle=cast(:b as jsonb))
        """).param("r",str(scope,"bundleRef")).param("t",str(scope,"tenant"))
        .param("s",str(scope,"sourceId")).param("b",bundle.toString()).query(Boolean.class).single())
      throw PublicationAccessFailure.network().at(authority(bundle));
  }

  void delta(JsonNode b,UUID object,JsonNode p,JsonNode contexts){
    var scope=b.get("scope");
    authorize(db,b);
    db.sql("""
        update ouf_udp.codelist_pending_occurrence o set status=:state,version=version+1
        from ouf_udp.codelist_property_state s where o.property_id=s.id and o.status='OPEN'
          and s.tenant_id=:t and s.source_id=:s and s.urban_id=:u and s.visible_hash is null
          and s.handoff_id<>:h and s.path=cast(:path as jsonb)
        """).param("t",str(scope,"tenant")).param("s",str(scope,"sourceId")).param("u",object)
        .param("h",str(p,"handoffId")).param("path",sourcePath(p).toString())
        .param("state","UPSERT".equals(str(p,"operation"))?"SUPERSEDED":"DELETED").update();
    if(p.has("codeResolutions"))save(b,null,null,List.of(new LotGraph.Contribution(object,p,contexts)));
  }

  private static JsonNode sourcePath(JsonNode p){
    var id=p.get("sourceIdentity");
    return JSON.valueToTree(List.of(str(id,"typeCode"),str(id,"sourceObjectId")));
  }

  static String family(JsonNode bundle,JsonNode leaf){
    var rule=leaf.at("/codelist/rule");
    if(!CodelistV2.leaf(leaf))return str(rule,"ruleId");
    var scope=bundle.get("scope");
    // Order can change on publication. Different identifier types select different registers.
    var routes=new ArrayList<String>();
    for(var route:rule.get("routes"))
      routes.add(hash(List.of(str(route,"field"),str(route,"criterion"),route.path("identifierType"))));
    Collections.sort(routes);
    return hash(List.of(str(scope,"tenant"),str(scope,"sourceId"),scope.path("typeCode"),
        bundle.at("/source/unitProfileRef/unitRef"),bundle.at("/source/mode"),leaf.at("/codelist/contract"),
        rule.get("target"),str(rule,"field"),routes));
  }

  static boolean doubt(JsonNode proof){
    return CodelistV2.third(proof) && "DOUBT".equals(proof.path("class").asText());
  }

  /** What a person is asked: the value, the other columns the rule compares and the entries offered. Never the date. */
  String question(String tenant,String source,String unit,String field,String iri,String family,JsonNode rule,
      Map<String,JsonNode> originals,JsonNode proof){
    var cells=new TreeMap<String,JsonNode>();
    cells.put(field,originals.getOrDefault(field,JSON.nullNode()));
    for(var route:rule.get("routes"))
      cells.put(str(route,"field"),originals.getOrDefault(str(route,"field"),JSON.nullNode()));
    var offered=new TreeSet<String>();
    for(var entry:proof.path("alternatives"))offered.add(entry.textValue());
    return protect(List.of(tenant,source,unit,field,iri,family,cells,offered));
  }

  private void save(JsonNode b,String partition,String visible,List<LotGraph.Contribution> items){
    var scope=b.get("scope");
    String tenant=str(scope,"tenant"),source=str(scope,"sourceId"),unit=str(b.at("/source/unitProfileRef"),"unitRef");
    var fields=index(b.get("include"),"field");
    var batch=JSON.createArrayNode();
    boolean csv="CSV".equals(b.at("/source/mode").asText());
    for(var item:items){
      var p=item.payload();
      if(!p.has("codeResolutions"))continue;
      var indices=visible==null?List.<Integer>of():item.position().indices();
      var path=visible==null?sourcePath(p):p.path("lotOccurrence");
      String revision=csv?str(p,"ingestionRunId"):Long.toString(ApiObservation.parse(LotIntake.map(p)).revision());
      for(var entry:p.get("codeResolutions").properties()){
        var proof=CodelistPendingService.single(entry.getValue());
        String iri=entry.getKey();
        var leaf=CodelistPendingService.fieldLeaf(fields,iri,proof);
        String field=str(leaf,"field");
        boolean v2=CodelistV2.value(proof);
        String family=family(b,leaf);
        var context=visible==null?item.record().required(iri):
            v2?CodelistPendingService.originals(leaf,item.record(),indices,csv,proof):
            CodelistPendingService.input(leaf,item.record(),indices,csv,p);
        var originals=v2?CodelistV2.originals(context):null;
        if(v2 && !CodelistV2.third(proof) && CodelistPendingService.missing(originals.getOrDefault(field,JSON.nullNode())))continue;
        var row=batch.addObject().put("urban_id",item.urban().toString()).put("source_revision",revision)
            .put("handoff_id",item.handoff()).put("field",field).put("iri",iri).put("family",family);
        row.set("path",path);
        row.set("context",context);
        if(v2){
          var rule=leaf.at("/codelist/rule");
          var metadata=JSON.createObjectNode();
          metadata.set("originals",context);
          for(var k:List.of("edition","generation","indexHash","snapshotHash"))metadata.set(k,rule.get(k));
          row.set("context",metadata);
        }
        row.set("proof",proof);
        row.put("observation_key",protect(List.of(tenant,source,unit,item.urban().toString(),revision,iri,path,v2?originals:context)));
        boolean unresolved=CodelistV2.third(proof)?!proof.has("iri"):"unresolved".equalsIgnoreCase(str(proof,"status"));
        if(unresolved && !CodelistV2.fieldMissing(proof)){
          row.put("code_key",CodelistV2.third(proof)?
              question(tenant,source,unit,field,iri,family,leaf.at("/codelist/rule"),originals,proof):
              protect(List.of(tenant,source,unit,field,iri,family,v2?originals:proof.get("original"))));
        }
      }
    }
    if(batch.isEmpty())return;
    db.sql("select pg_advisory_xact_lock(hashtextextended(:k,0))")
        .param("k","codelist:"+hash(List.of(tenant,source))).query().singleRow();
    db.sql("""
        insert into ouf_udp.codelist_property_state(tenant_id,source_id,unit_ref,bundle_ref,partition_id,visible_hash,
          urban_id,source_revision,handoff_id,field,iri,family,path,context,proof,observation_key,code_key)
        select :t,:s,:unit,:ref,:partition,:visible,x.* from jsonb_to_recordset(cast(:batch as jsonb)) as x(
          urban_id uuid,source_revision text,handoff_id text,field text,iri text,family text,path jsonb,
          context jsonb,proof jsonb,observation_key text,code_key text)
        on conflict(handoff_id,iri) do nothing
        """).param("t",tenant).param("s",source).param("unit",unit).param("ref",str(scope,"bundleRef"))
        .param("partition",partition,java.sql.Types.VARCHAR).param("visible",visible,java.sql.Types.VARCHAR)
        .param("batch",batch.toString()).update();
    String filter=" from ouf_udp.codelist_property_state s where s.code_key is not null and "+
        (visible==null?"s.handoff_id=:key":"s.visible_hash=:key");
    String key=visible==null?items.getFirst().handoff():visible;
    db.sql("insert into ouf_udp.codelist_pending(code_key) select distinct s.code_key"+filter+
        " and s.proof->>'class' is distinct from 'NEGATIVE' on conflict do nothing")
        .param("key",key).update();
    db.sql("""
        insert into ouf_udp.codelist_pending_occurrence as o(pending_id,observation_key,property_id,reason,checked_hash,question_version)
        select case when s.proof->>'class'='NEGATIVE' then null else p.id end,s.observation_key,s.id,s.proof->>'reason',s.proof->>'ruleHash',2
        from (select * %s) s left join ouf_udp.codelist_pending p using(code_key)
        on conflict(observation_key) do update set property_id=excluded.property_id,pending_id=excluded.pending_id,latest_proof=null,version=o.version+1,
          status='OPEN',reason=excluded.reason,checked_hash=excluded.checked_hash,
          question_version=excluded.question_version
        where o.property_id<>excluded.property_id and o.status='SUPERSEDED'
        """.formatted(filter)).param("key",key).update();
  }
}
