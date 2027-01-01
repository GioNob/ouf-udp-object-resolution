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
    retain(b,partition,visible);
    supersede(partition,visible);
    if(CodelistValueVerifier.present(b))save(b,partition,visible,items);
  }

  // A retained handoff has no new contribution. Keep its exact predecessor for keepChoices.
  private void retain(JsonNode b,String partition,String visible){
    if(!CodelistValueVerifier.present(b))return;
    db.sql("""
        insert into ouf_udp.codelist_property_state(tenant_id,source_id,unit_ref,bundle_ref,partition_id,visible_hash,
          urban_id,source_revision,handoff_id,field,iri,family,path,context,proof,observation_key,code_key,row_key)
        select s.tenant_id,s.source_id,s.unit_ref,n.bundle_ref,:p,:h,s.urban_id,s.source_revision,s.handoff_id,
          s.field,s.iri,s.family,s.path,s.context,coalesce(q.latest_proof,s.proof),'retained:'||s.id,s.code_key,s.row_key
        from ouf_udp.lot_partition p join ouf_udp.codelist_property_state s on s.visible_hash=p.visible_hash
        join ouf_udp.codelist_pending_occurrence q on q.property_id=s.id and q.status='OPEN' and q.pending_id is not null
        join ouf_udp.lot_object o on o.visible_hash=:h and o.urban_object_id=s.urban_id and o.body->>'handoffId'=s.handoff_id
        join ouf_udp.lot_authorized a on a.bundle_ref=s.bundle_ref
        join ouf_udp.lot_authorized n on n.bundle_ref=:ref and n.tenant_id=s.tenant_id and n.source_id=s.source_id
        where p.id=:p and n.bundle->'include'=a.bundle->'include' and n.bundle->'source'=a.bundle->'source'
          and o.body->'conceptStatus'->>s.iri='unresolved'
        on conflict(visible_hash,handoff_id,iri) do nothing
        """).param("p",partition).param("h",visible).param("ref",str(b.get("scope"),"bundleRef")).update();
  }

  /** The values of some rows of a grouped lot, before its publication. Nobody asks about them until publish(). */
  void write(JsonNode b,String partition,String visible,List<LotGraph.Contribution> items,
      java.util.function.Function<LotGraph.Contribution,String> record){
    store(b,partition,visible,states(b,visible,items,item->rowKey(item,record.apply(item))));
  }

  // Occurrences written by one transaction under the source lock.
  int batch=5_000;

  /**
   * The questions of a grouped lot whose values are already written. Under the source lock, in the publication.
   *
   * <pre>
   * (absent) -- publication --> CLOSING -- no question of the earlier loads is open --> ASKING -- every value asked --> (absent)
   * </pre>
   *
   * Two batches at most belong to the publication, enough for nearly every lot. The others follow at once, each in its
   * own transaction, and the partition publishes nothing else until they are written.
   */
  void publish(JsonNode b,String partition,String visible){
    retain(b,partition,visible);
    db.sql("insert into ouf_udp.lot_question_work(visible_hash,partition_id) values(:h,:p)")
        .param("h",visible).param("p",partition).update();
    for(int i=0;i<2 && step(b,visible);i++);
  }

  static boolean asking(JdbcClient db,String partition){
    return db.sql("select exists(select from ouf_udp.lot_question_work where partition_id=:p)").param("p",partition)
        .query(Boolean.class).single();
  }
  List<String> unfinished(){
    return db.sql("select visible_hash from ouf_udp.lot_question_work order by visible_hash").query(String.class).list();
  }
  /** One batch of an interrupted publication, in a transaction of the caller. False when nothing is left. */
  boolean step(String visible){
    var bundle=db.sql("""
        select p.bundle::text from ouf_udp.lot_question_work w join ouf_udp.lot_generation g using(visible_hash)
        join ouf_udp.lot_candidate c on c.id=g.candidate_id join ouf_udp.lot_profile p using(bundle_ref) where w.visible_hash=:h
        """).param("h",visible).query(String.class).optional().map(LotContract::read);
    if(bundle.isEmpty())return false;
    var scope=bundle.get().get("scope");
    ApiQuarantineService.lockSource(db,str(scope,"tenant"),str(scope,"sourceId"));
    return step(bundle.get(),visible);
  }

  private boolean step(JsonNode b,String visible){
    // Another process may have finished it while this one was waiting for the source.
    var work=db.sql("select partition_id,closed,after from ouf_udp.lot_question_work where visible_hash=:h for update")
        .param("h",visible).query().listOfRows();
    if(work.isEmpty())return false;
    var at=work.getFirst();
    int left=batch;
    if(!Boolean.TRUE.equals(at.get("closed"))){
      left-=supersede((String)at.get("partition_id"),visible,batch);
      if(left==0)return true;
      db.sql("update ouf_udp.lot_question_work set closed=true where visible_hash=:h").param("h",visible).update();
    }
    var ids=!CodelistValueVerifier.present(b)?List.<String>of():db.sql("""
        select s.id::text from ouf_udp.codelist_property_state s
        where s.visible_hash=:h and s.code_key is not null and s.id>:after order by s.id limit :n
        """).param("h",visible).param("after",at.get("after")).param("n",left).query(String.class).list();
    if(!ids.isEmpty()){
      lock(b);
      questions(b,"s.id=any(cast(cast(:key as text[]) as uuid[]))",ids.toArray(String[]::new));
      // A row may have been withdrawn while the questions of its version were still being written.
      db.sql("select ouf_udp.hide_withdrawn(:p,null) where exists(select from ouf_udp.lot_hidden where visible_hash=:h)")
          .param("p",at.get("partition_id")).param("h",visible).query(rs->{});
    }
    if(ids.size()<left){
      db.sql("delete from ouf_udp.lot_question_work where visible_hash=:h").param("h",visible).update();
      return false;
    }
    db.sql("update ouf_udp.lot_question_work set after=cast(:id as uuid) where visible_hash=:h")
        .param("id",ids.getLast()).param("h",visible).update();
    return true;
  }

  private void lock(JsonNode b){
    var scope=b.get("scope");
    db.sql("select pg_advisory_xact_lock(hashtextextended(:k,0))")
        .param("k","codelist:"+hash(List.of(str(scope,"tenant"),str(scope,"sourceId")))).query().singleRow();
  }

  private void supersede(String partition,String visible){
    db.sql("""
        update ouf_udp.codelist_pending_occurrence o set status='SUPERSEDED',version=version+1
        from ouf_udp.codelist_property_state s where o.property_id=s.id and o.status='OPEN'
          and s.partition_id=:p and s.visible_hash<>:visible
        """).param("p",partition).param("visible",visible).update();
  }

  private int supersede(String partition,String visible,int limit){
    return db.sql("""
        update ouf_udp.codelist_pending_occurrence o set status='SUPERSEDED',version=version+1
        where o.id in (select p.id from ouf_udp.codelist_pending_occurrence p join ouf_udp.codelist_property_state s on s.id=p.property_id
          where p.status='OPEN' and s.partition_id=:p and s.visible_hash<>:visible limit :n)
        """).param("p",partition).param("visible",visible).param("n",limit).update();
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
    boolean lot=visible!=null;
    var batch=states(b,visible,items,new RowKeys(b,"CSV".equals(b.at("/source/mode").asText()),lot,items)::of);
    if(batch.isEmpty() && !lot)return;
    lock(b);
    store(b,partition,visible,batch);
    questions(b,lot?"s.visible_hash=:key":"s.visible_hash is null and s.handoff_id=:key",lot?visible:items.getFirst().handoff());
  }

  private com.fasterxml.jackson.databind.node.ArrayNode states(JsonNode b,String visible,List<LotGraph.Contribution> items,
      java.util.function.Function<LotGraph.Contribution,String> rows){
    boolean lot=visible!=null;
    var scope=b.get("scope");
    String tenant=str(scope,"tenant"),source=str(scope,"sourceId"),unit=str(b.at("/source/unitProfileRef"),"unitRef");
    var fields=index(b.get("include"),"field");
    var batch=JSON.createArrayNode();
    boolean csv="CSV".equals(b.at("/source/mode").asText());
    // The same for every value of a column.
    var families=new HashMap<String,String>();
    for(var item:items){
      var p=item.payload();
      if(!p.has("codeResolutions"))continue;
      var indices=!lot?List.<Integer>of():item.position().indices();
      var path=!lot?sourcePath(p):p.path("lotOccurrence");
      String revision=csv?str(p,"ingestionRunId"):Long.toString(ApiObservation.parse(LotIntake.map(p)).revision());
      for(var entry:p.get("codeResolutions").properties()){
        var proof=CodelistPendingService.single(entry.getValue());
        String iri=entry.getKey();
        var leaf=CodelistPendingService.fieldLeaf(fields,iri,proof);
        String field=str(leaf,"field");
        boolean v2=CodelistV2.value(proof);
        String family=families.computeIfAbsent(field,k->family(b,leaf));
        var context=!lot?item.record().required(iri):
            v2?CodelistPendingService.originals(leaf,item.record(),indices,csv,proof):
            CodelistPendingService.input(leaf,item.record(),indices,csv,p);
        var originals=v2?CodelistV2.originals(context):null;
        if(v2 && !CodelistV2.third(proof) && CodelistPendingService.missing(originals.getOrDefault(field,JSON.nullNode())))continue;
        var row=batch.addObject().put("urban_id",item.urban().toString()).put("source_revision",revision)
            .put("handoff_id",item.handoff()).put("field",field).put("iri",iri).put("family",family);
        String same=rows.apply(item);
        if(same!=null)row.put("row_key",protect(List.of(tenant,source,unit,same)));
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
        // Each load asks for itself: a source gives an unchanged record with the revision it already had, and keepChoices
        // finds the choice only while the question of the preceding load is still its own.
        row.put("observation_key",protect(List.of(tenant,source,unit,item.urban().toString(),revision,lot?visible:item.handoff(),
            iri,path,v2?originals:context)));
        boolean unresolved=CodelistV2.third(proof)?!proof.has("iri"):"unresolved".equalsIgnoreCase(str(proof,"status"));
        if(unresolved && !CodelistV2.fieldMissing(proof)){
          row.put("code_key",CodelistV2.third(proof)?
              question(tenant,source,unit,field,iri,family,leaf.at("/codelist/rule"),originals,proof):
              protect(List.of(tenant,source,unit,field,iri,family,v2?originals:proof.get("original"))));
        }
      }
    }
    return batch;
  }

  private void store(JsonNode b,String partition,String visible,JsonNode batch){
    if(batch.isEmpty())return;
    var scope=b.get("scope");
    db.sql("""
        insert into ouf_udp.codelist_property_state(tenant_id,source_id,unit_ref,bundle_ref,partition_id,visible_hash,
          urban_id,source_revision,handoff_id,field,iri,family,path,context,proof,observation_key,code_key,row_key)
        select :t,:s,:unit,:ref,:partition,:visible,x.* from jsonb_to_recordset(cast(:batch as jsonb)) as x(
          urban_id uuid,source_revision text,handoff_id text,field text,iri text,family text,path jsonb,
          context jsonb,proof jsonb,observation_key text,code_key text,row_key text)
        on conflict(visible_hash,handoff_id,iri) do nothing
        """).param("t",str(scope,"tenant")).param("s",str(scope,"sourceId"))
        .param("unit",str(b.at("/source/unitProfileRef"),"unitRef")).param("ref",str(scope,"bundleRef"))
        .param("partition",partition,java.sql.Types.VARCHAR).param("visible",visible,java.sql.Types.VARCHAR)
        .param("batch",batch.toString()).update();
  }

  private void questions(JsonNode b,String rows,Object key){
    String filter=" from ouf_udp.codelist_property_state s where s.code_key is not null and "+rows;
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
    var scope=b.get("scope");
    keepChoices(str(scope,"tenant"),str(scope,"sourceId"),filter,key);
  }

  /**
   * D-190: the same source row keeps the choice while value, context and entries offered do not change.
   * Only the preceding load of that row counts. Any other row with the same value asks again.
   */
  private void keepChoices(String tenant,String source,String filter,Object key){
    if(!db.sql("select exists(select from ouf_udp.codelist_decision where tenant_id=:t and source_id=:s)")
        .param("t",tenant).param("s",source).query(Boolean.class).single())return;
    db.sql("""
        with kept as (
          update ouf_udp.codelist_pending_occurrence o set decision_id=a.decision_id
          from (select * %s) s left join ouf_udp.lot_build load on load.visible_hash=s.visible_hash left join lateral (
            -- The rows of a grouped lot are written before its publication: they count from the publication, together.
            select b.id from ouf_udp.codelist_property_state b left join ouf_udp.lot_build w on w.visible_hash=b.visible_hash
            where b.row_key=s.row_key and b.iri=s.iri and (w.state is null or w.state='PUBLISHED')
              and coalesce(w.position,b.position)<coalesce(load.position,s.position)
            order by coalesce(w.position,b.position) desc limit 1) prior on true
          join ouf_udp.codelist_pending_occurrence q on q.property_id=case when starts_with(s.observation_key,'retained:')
            then substring(s.observation_key from 10)::uuid else prior.id end
          join ouf_udp.codelist_answer a on a.occurrence_id=q.id
          where o.property_id=s.id and o.status='OPEN' and o.decision_id is null
            and q.pending_id=o.pending_id and a.decision_id is not null
          returning a.decision_id)
        insert into ouf_udp.codelist_decision_work(decision_id)
        select distinct d.id from kept join ouf_udp.codelist_decision d on d.id=kept.decision_id where d.iri is not null
        on conflict(decision_id) do update set due=clock_timestamp()
        """.formatted(filter)).param("key",key).update();
  }

  /**
   * The row as the source knows it: its record in an API, the declared key of a file, otherwise the whole content.
   * Positions in a file are not an identity. Equal rows without a key are told apart only by their number.
   */
  private final class RowKeys {
    private final boolean csv;
    private final Map<String,String> records=new HashMap<>();
    RowKeys(JsonNode bundle,boolean csv,boolean lot,List<LotGraph.Contribution> items){
      this.csv=csv;
      if(!csv && lot)db.sql("""
          select handoff_id,root_id from ouf_udp.lot_observation
          where handoff_id in (select jsonb_array_elements_text(cast(:h as jsonb)))
          """).param("h",JSON.valueToTree(items.stream().map(LotGraph.Contribution::handoff).toList()).toString())
          .query((r,i)->records.put(r.getString(1),r.getString(2))).list();
      if(csv){
        var ordinals=new TreeMap<Long,JsonNode>();
        for(var item:items)if(item.payload().has("codeResolutions"))ordinals.put(item.position().ordinal(),item.record());
        var equal=new HashMap<String,Integer>();
        ordinals.forEach((ordinal,record)->{
          String content=content(bundle,record);
          records.put(ordinal.toString(),numbered(content,equal.merge(content,1,Integer::sum)));
        });
      }
    }
    String of(LotGraph.Contribution item){
      var p=item.payload();
      if(!p.has("lotOccurrence"))return hash(sourcePath(p));
      return rowKey(item,records.get(csv?Long.toString(item.position().ordinal()):item.handoff()));
    }
  }

  private static String rowKey(LotGraph.Contribution item,String record){
    var at=item.position();
    return record==null?null:hash(List.of(record,at.node(),at.step(),at.indices()));
  }

  static String numbered(String content,int number){return hash(List.of(content,number));}

  static String content(JsonNode bundle,JsonNode record){
    var key=key(bundle,record);
    return hash(key==null?List.of("CONTENT",record):List.of("KEY",key));
  }
  private static JsonNode key(JsonNode bundle,JsonNode record){
    if(bundle.path("groups").isEmpty())return null;
    var group=LotGraph.group(bundle,record);
    if(group.path("key").isEmpty())return null;
    var cells=JSON.createArrayNode().add(group.get("id"));
    for(var field:group.get("key"))cells.add(record.path(field.textValue()));
    return cells;
  }
}
