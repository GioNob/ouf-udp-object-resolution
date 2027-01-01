package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/** One installed and authorized source, a file or a vertical API. Rows carry synthetic v3 proofs, everything else is the real schema. */
final class CodelistDoubtFixture {
  static final String KEY=Base64.getEncoder().encodeToString(new byte[32]);
  static final List<String> AB=List.of("urn:fixture:a","urn:fixture:b");
  record Row(UUID object,String code,String title,String when,List<String> offered){}
  final JdbcClient db;
  final TransactionTemplate tx;
  final CodelistPendingRepository pending;
  final String tenant,source=UUID.randomUUID().toString(),partition=UUID.randomUUID().toString();
  final ObjectNode bundle;
  final boolean api;
  final JsonNode vector;
  String ref,visible;
  /** Objects that already carry a value for the property, so that no link can be added. */
  final Set<UUID> occupied=new HashSet<>();
  private int revision,sequence;
  /** A vertical API gives an unchanged record with the revision it already had. */
  boolean sameRevision;

  CodelistDoubtFixture(JdbcClient db,TransactionTemplate tx,CodelistPendingRepository pending,String tenant,String label,
      String contextLabel)throws Exception{
    this(db,tx,pending,tenant,label,contextLabel,false);
  }
  CodelistDoubtFixture(JdbcClient db,TransactionTemplate tx,CodelistPendingRepository pending,String tenant,String label,
      String contextLabel,boolean api)throws Exception{
    this.api=api;
    this.db=db;this.tx=tx;this.pending=pending;this.tenant=tenant;
    var v=CodelistV3Test.vector("08-intersection");
    var rule=(ObjectNode)v.at("/published/rule");
    rule.put("field",name("code")).putArray("dependsOn").add(name("title")).add(name("when"));
    for(var route:rule.get("routes"))((ObjectNode)route).put("field",name(str(route,"field")));
    ((ObjectNode)rule.get("validity")).put("clock","FIELD_DATE").put("field",name("when")).remove("date");
    ((ObjectNode)v.get("published")).put("ruleHash",hash(rule));
    vector=v;
    bundle=(ObjectNode)CodelistV2FlowTest.candidate(v).get("mapping");
    bundle.put("contract","ouf.mapping-bundle.v1").put("configurationHash",hash("configuration"));
    ((ObjectNode)bundle.get("model")).put("contract","ouf.row-model.v2");
    ((ObjectNode)bundle.get("scope")).put("tenant",tenant).put("sourceId",source).put("typeCode","record");
    ((ObjectNode)bundle.get("source")).put("mode",api?"SCHEMA":"CSV").putObject("unitProfileRef").put("unitRef",partition);
    ((ObjectNode)bundle.at("/include/0")).put("dataAccessLabel",label);
    ((ObjectNode)bundle.withArray("include").addObject().put("field",name("title")).put("dataAccessLabel",contextLabel)
        .putObject("target")).put("node","record").put("propertyIri","urn:fixture:title");
    db.sql("insert into ouf_udp.lot_partition(id) values(:p)").param("p",partition).update();
    install();
  }

  /** Fields of an API are JSON pointers. */
  private String name(String column){return api?"/"+column:column;}

  /** The unchanged identity of a record of the API is its object here, as the adapter keeps it. */
  static void observation(ObjectNode payload,UUID object,int revision){
    payload.put("operation","UPSERT").putObject("sourceIdentity").put("typeCode","record").put("sourceObjectId",object.toString())
        .put("sourceRevision",Integer.toString(revision)).put("observedAt","2026-10-01T00:00:00Z");
    payload.putObject("changeRepresentation").put("mode","FULL_SNAPSHOT").putNull("eventSequence");
    payload.putObject("apiObservation").put("kind","EVENT").put("epoch","first").put("renderedSchemaVersion","v1")
        .put("itemSha256","a".repeat(64)).putNull("generation").putNull("snapshotAt");
  }

  String iri(){return bundle.at("/include/0/target/propertyIri").textValue();}

  void install(){
    ref=UUID.randomUUID()+":1:"+hash("bundle");
    ((ObjectNode)bundle.get("scope")).put("bundleRef",ref);
    bundle.put("configRevision",++revision).remove("bundleHash");
    bundle.put("bundleHash",unsigned(bundle,"bundleHash"));
    var attestation=UUID.randomUUID();
    tx.executeWithoutResult(status->{
      db.sql("""
          insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,enabled,outcome_contract)
          values(:r,:t,:s,cast(:b as jsonb),true,'ouf.lot-outcome.v1')
          """).param("r",ref).param("t",tenant).param("s",source).param("b",bundle.toString()).update();
      db.sql("""
          insert into ouf_udp.lot_attestation(attestation_ref,tenant_id,source_id,bundle_ref,candidate_hash,publication_hash,
            bundle_hash,configuration_hash,config_revision,capabilities,expires_at)
          values(:a,:t,:s,:r,'candidate','publication',:h,:c,:n,jsonb_build_object('onboardingVersionId',cast(:a as text)),clock_timestamp()+interval '1 day')
          """).param("a",attestation).param("t",tenant).param("s",source).param("r",ref).param("h",str(bundle,"bundleHash"))
          .param("c",str(bundle,"configurationHash")).param("n",revision).update();
      db.sql("""
          insert into ouf_udp.lot_install_request(attestation_ref,candidate_hash,mapping,attestations)
          values(:a,'candidate',cast(:b as jsonb),'[]')
          """).param("a",attestation).param("b",bundle.toString()).update();
      db.sql("insert into ouf_udp.lot_asset(attestation_ref,file_hash,unit_hash,row_hashes) values(:a,'file','unit','[]')")
          .param("a",attestation).update();
      db.sql("update ouf_udp.lot_install_job set state='INSTALLED' where attestation_ref=:a").param("a",attestation).update();
      db.sql("insert into ouf_udp.lot_installation(bundle_ref,attestation_ref,ingestion_attestation) values(:r,:a,'synthetic')")
          .param("r",ref).param("a",attestation).update();
      control("ONBOARDING","install",null);
      for(String producer:List.of("ONBOARDING","AUTHORIZATION")){
        var event=UUID.randomUUID();
        db.sql("""
            insert into ouf_udp.lot_authority_event(producer,event_id,tenant_id,source_id,bundle_ref,version,seq,effective_at,fresh_until,denied)
            values(:p,:e,:t,:s,:r,:n,1,clock_timestamp()-interval '1 minute',clock_timestamp()+interval '1 day',false)
            """).param("p",producer).param("e",event).param("t",tenant).param("s",source).param("r",ref).param("n",revision).update();
        db.sql("""
            insert into ouf_udp.lot_control(producer,event_id,tenant_id,source_id,bundle_ref,kind,body_hash,authority_seq,authority_version,withdrawal_head)
            values(:p,:e,:t,:s,:r,'authority','synthetic',1,1,0)
            """).param("p",producer).param("e",event).param("t",tenant).param("s",source).param("r",ref).update();
        db.sql("""
            insert into ouf_udp.lot_v62(producer,event_id,tenant_id,source_id,bundle_ref,scope,applies,version_id,
              authority_seq,authority_version,withdrawal_head,wire_body,body_hash,receipt_ref)
            values(:p,:e,:t,:s,:r,:r,true,:a,1,1,0,'{}','synthetic',gen_random_uuid())
            """).param("p",producer).param("e",event).param("t",tenant).param("s",source).param("r",ref).param("a",attestation).update();
      }
    });
  }

  private void control(String producer,String kind,Long sequence){
    db.sql("""
        insert into ouf_udp.lot_control(producer,event_id,tenant_id,source_id,bundle_ref,kind,body_hash,source_seq,version_id,effective_at)
        values(:p,gen_random_uuid(),:t,:s,:r,:k,'synthetic',:n,gen_random_uuid(),clock_timestamp())
        """).param("p",producer).param("t",tenant).param("s",source).param("r",ref).param("k",kind)
        .param("n",sequence,java.sql.Types.BIGINT).update();
  }

  void revoke(){control("ONBOARDING","withdrawal",1L);}

  /** The values are written in parts before the publication, as LotBuild does. */
  boolean grouped;
  // Fewer than the values of nearly every load: the questions are written in more than one transaction.
  int batch=2;

  private void publishGrouped(String h,List<LotGraph.Contribution> items){
    db.sql("insert into ouf_udp.lot_build(visible_hash,candidate_id,fence,inputs,shared) values(:h,:h,1,'inputs','{}')").param("h",h).update();
    var index=new LotIndex(id->id);
    for(var item:items)index.occurrence(CodelistPendingRepository.content(bundle,item.record()),item.position().ordinal());
    index.settle(key->null);
    index.enumerate();
    for(var item:items.reversed())pending.write(bundle,partition,h,List.of(item),c->api?hash(c.urban().toString()):
        CodelistPendingRepository.numbered(CodelistPendingRepository.content(bundle,c.record()),index.number(c.position().ordinal())));
    db.sql("update ouf_udp.lot_build set state='COMPLETE' where visible_hash=:h").param("h",h).update();
    db.sql("""
        update ouf_udp.lot_build set state='PUBLISHED',published_at=transaction_timestamp(),position=nextval('ouf_udp.codelist_position')
        where visible_hash=:h
        """).param("h",h).update();
    pending.batch=batch;
    pending.publish(bundle,partition,h);
  }

  /** Same order as LotPromotion: source lock, objects, occurrences, then the visible pointer. */
  String load(List<Row> rows){
    String loaded=publish(rows);
    if(grouped)while(Boolean.TRUE.equals(tx.execute(status->pending.step(loaded))));
    return loaded;
  }
  String publish(List<Row> rows){return publish(rows,null);}
  String publish(List<Row> rows,UUID kept){
    return tx.execute(status->{
      ApiQuarantineService.lockSource(db,tenant,source);
      String h=UUID.randomUUID().toString();
      db.sql("insert into ouf_udp.lot_candidate(id,partition_id,bundle_ref,lot,state) values(:h,:p,:r,cast(:l as jsonb),'PROMOTED')")
          .param("h",h).param("p",partition).param("r",ref).param("l",JSON.createObjectNode().put("sequenceNo",++sequence).toString()).update();
      db.sql("insert into ouf_udp.lot_generation(visible_hash,candidate_id,partition_id,seq,document) values(:h,:h,:p,:n,'{}')")
          .param("h",h).param("p",partition).param("n",sequence).update();
      var raw=api?raw():null;
      var items=new ArrayList<LotGraph.Contribution>();
      for(var row:rows){
        // Unique by itself: here no occurrence stands behind it, as for a file.
        String handoff="api:"+hash(UUID.randomUUID().toString()).substring(7);
        db.sql("""
            insert into ouf_udp.lot_object(visible_hash,urban_object_id,canonical_type,body)
            values(:h,:u,'urn:fixture:type',jsonb_build_object('handoffId',cast(:o as text),'properties',cast(:values as jsonb),
              'conceptStatus',jsonb_build_object(cast(:iri as text),'unresolved')))
            """).param("h",h).param("u",row.object()).param("o",handoff).param("iri",iri())
            .param("values",occupied.contains(row.object())?JSON.createObjectNode().put(iri(),"urn:other").toString():"{}").update();
        var p=JSON.createObjectNode().put("handoffId",handoff).put("ingestionRunId",h);
        p.putObject("lotOccurrence").put("node",bundle.at("/include/0/target/node").textValue()).put("group","g")
            .put("step",0).put("ordinal",items.size()).putArray("indices");
        p.putObject("codeResolutions").set(iri(),proof(row));
        p.putObject("canonicalPayload");
        if(api){
          observation(p,row.object(),sameRevision?1:sequence);
          db.sql("""
              insert into ouf_udp.lot_delivery(handoff_id,candidate_id,receipt,item,payload,raw_id,idempotency_key,key_digest,row_ref,occurrence_key,root_id)
              values(:h,:c,gen_random_uuid(),'{}','{}',:raw,:h,:h,:h,:h,:root)
              """).param("h",handoff).param("c",h).param("raw",raw).param("root",hash(row.object().toString())).update();
        }
        items.add(new LotGraph.Contribution(row.object(),p,record(row)));
      }
      // Same object and handoff, with no new contribution for the retained row.
      if(kept!=null)org.junit.jupiter.api.Assertions.assertEquals(1,db.sql("""
          insert into ouf_udp.lot_object(visible_hash,urban_object_id,revision_id,canonical_type,body)
          select :h,urban_object_id,revision_id,canonical_type,body from ouf_udp.lot_object
          where visible_hash=:previous and urban_object_id=:id
          """).param("h",h).param("previous",visible).param("id",kept).update());
      if(grouped)publishGrouped(h,items);
      else pending.promote(bundle,partition,h,items);
      db.sql("update ouf_udp.lot_partition set seq=:n,visible_hash=:h where id=:p")
          .param("n",sequence).param("h",h).param("p",partition).update();
      return visible=h;
    });
  }

  static ObjectNode record(Row row){
    return JSON.createObjectNode().put("code",row.code()).put("title",row.title()).put("when",row.when());
  }

  UUID raw(){
    var id=UUID.randomUUID();
    db.sql("""
        insert into ouf_udp.lake_object(lake_object_id,tenant_id,source_id,type_code,tier,content_hash,media_type,
          logical_size_bytes,locator,state,retention_class,access_label,retention_until)
        values(:raw,:t,:s,'record','RAW',:hash,'application/json',100,:locator,'VERIFIED','AUDIT','OPEN',
          transaction_timestamp()+interval '1 day')
        """).param("raw",id).param("t",tenant).param("s",source).param("hash","sha256:"+id.toString().replace("-","").repeat(2))
        .param("locator","fixture-"+id).update();
    return id;
  }

  ObjectNode proof(Row row){
    var rule=bundle.at("/include/0/codelist/rule");
    var proof=JSON.createObjectNode().put("contract","ouf.codelist.value.v3");
    for(var k:List.of("ruleId","ruleVersion","indexHash","revisionId","target","dependsOn"))proof.set(k,rule.get(k));
    proof.set("ruleHash",bundle.at("/include/0/codelist/ruleHash"));
    var originals=proof.putArray("originals");
    originals.addObject().put("field",name("code")).put("original",row.code());
    originals.addObject().put("field",name("title")).put("original",row.title());
    originals.addObject().put("field",name("when")).put("original",row.when());
    proof.put("referenceDate",row.when()).putArray("routesUsed");
    if(row.offered().isEmpty())return proof.put("class","NEGATIVE").put("reason","NONE");
    proof.put("class","DOUBT").put("reason","CONFLICTING_EVIDENCE").set("alternatives",JSON.valueToTree(row.offered()));
    return proof;
  }

  long groups(){
    return db.sql("""
        select count(distinct o.pending_id) from ouf_udp.codelist_pending_occurrence o
        join ouf_udp.codelist_property_state s on s.id=o.property_id
        where s.tenant_id=:t and s.source_id=:s and o.status='OPEN'
        """).param("t",tenant).param("s",source).query(Long.class).single();
  }
}
