package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Writes the generation of a grouped lot in parts, before its publication and outside the source lock (D-195).
 *
 * <pre>
 * (absent) -- begin --> BUILDING -- complete --> COMPLETE -- LotPromotion, pointer moved --> PUBLISHED
 *              BUILDING -- begin, same inputs --> BUILDING: the parts already written stay, only the others are written
 *              BUILDING, COMPLETE -- begin, other inputs --> BUILDING, empty
 *              COMPLETE -- begin, same inputs --> COMPLETE: nothing to write again
 * </pre>
 *
 * Nobody can read a generation before PUBLISHED. Each part has a transaction of its own that holds the row of lot_build
 * in shared mode: a new attempt waits for it, then the parts of the old one find another fence and write nothing.
 * Every identifier derives from the content, hence an interrupted attempt needs no cleaning and no person.
 */
final class LotBuild {
  // Part of the inputs: another form of the rows never mixes with the rows of an earlier version.
  private static final String VERSION="ouf.lot-build.v1";
  private static final int EDGES=5_000,POLL_SECONDS=15;

  /** The attempt has lost its lot: another worker, a revocation or an expired reservation. Nothing to record. */
  static final class Lost extends RuntimeException {
    Lost(){super("UDP_LOT_ATTEMPT_LOST");}
  }
  /** @param withdrawals what the source had withdrawn when retired was computed: a cheap comparison for the publication */
  record Built(String visible,String inputs,long fence,String withdrawals,boolean retired){}
  record Known(Map<String,UUID> base,Map<String,List<LotGraph.External>> external){}
  private record Part(String[] handoffs){
    // The order of the elements is fixed: the ends and the number tell which they are.
    UUID id(){return uuid(handoffs[0],handoffs[handoffs.length-1],Integer.toString(handoffs.length));}
  }
  private record Edge(UUID from,String iri,UUID to){}
  private record Element(LotGraph.Contribution contribution,String root){}

  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final CodelistPendingRepository pending;
  private final LotElements elements;
  private final LotIntake.Scope key;
  private final long fence;
  private final int workers,size;
  private final java.util.function.Function<JsonNode,LakeCatalogRepository.LakeObject> originals;
  private final JsonNode attested;
  private final Runnable alive;
  // Every handoff of the lot in order: the place of its result.
  private String[] ordered;
  private final String visible;
  private static final org.slf4j.Logger LOG=org.slf4j.LoggerFactory.getLogger(LotBuild.class);

  /**
   * @param size      elements of a part. The rows are never divided
   * @param originals the verified original of a payload
   * @param attested  the ordered hashes approved for the file, null for an interface
   * @param alive     called now and then by the calling thread, throws when the attempt must stop
   */
  LotBuild(JdbcClient db,TransactionTemplate tx,CodelistPendingRepository pending,LotElements elements,LotIntake.Scope key,long fence,
           int workers,int size,java.util.function.Function<JsonNode,LakeCatalogRepository.LakeObject> originals,JsonNode attested,Runnable alive){
    this.db=db;
    this.tx=tx;
    this.pending=pending;
    this.elements=elements;
    this.key=key;
    this.fence=fence;
    this.workers=workers;
    this.size=size;
    this.originals=originals;
    this.attested=attested;
    this.alive=alive;
    visible=visible(elements.event);
  }

  static String visible(JsonNode event){return hash(List.of("visible",str(event,"outcomeHash")));}

  private static UUID uuid(String... parts){
    return UUID.nameUUIDFromBytes(String.join("\n",parts).getBytes(StandardCharsets.UTF_8));
  }

  /** Every attempt leaves its beginning, its end and the reason why it stopped. Never a value of the source. */
  Built run(){
    long start=System.nanoTime();
    LOG.info("UDP_LOT_BUILD_STARTED lot={} attempt={}",key.id(),fence);
    try{
      var built=build();
      LOG.info("UDP_LOT_BUILD_COMPLETE lot={} attempt={} ms={}",key.id(),fence,(System.nanoTime()-start)/1_000_000);
      return built;
    }catch(RuntimeException stopped){
      LOG.info("UDP_LOT_BUILD_STOPPED lot={} attempt={} ms={} reason={}",key.id(),fence,(System.nanoTime()-start)/1_000_000,
          stopped instanceof Lost?stopped.getMessage():LotRetry.of(stopped).reason());
      throw stopped;
    }
  }

  private Built build(){
    var bundle=elements.bundle;
    var event=elements.event;
    boolean controlled=CodelistValueVerifier.present(bundle);
    check(!controlled || pending!=null);
    var parts=parts();
    var index=new LotIndex(urban->uuid("revision",visible,urban.toString()));
    boolean numbered=controlled && elements.csv;
    if(LotGraph.crossing(bundle) || numbered)each(parts,part->{
      var graph=new LotGraph(bundle,event,JSON.createObjectNode(),elements.columns,index);
      var rows=new HashSet<Long>();
      for(var e:read(part)){
        var c=e.contribution();
        graph.identify(c);
        if(numbered && c.payload().has("codeResolutions") && rows.add(c.position().ordinal()))
          index.occurrence(CodelistPendingRepository.content(bundle,c.record()),c.position().ordinal());
      }
    });
    var known=known(db,key,event.at("/lot/baseVisibleHash").textValue(),index.scoped(),index.wanted);
    index.settle(known.base());
    index.available.putAll(known.external());
    var shared=elements.shared();
    var links=new TreeMap<String,Object>();
    known.external().forEach((digest,found)->links.put(digest,
        found.stream().map(x->List.of(x.urban().toString(),x.visible())).sorted(Comparator.comparing(Object::toString)).toList()));
    String inputs=hash(List.of(VERSION,key.ref(),hash(elements.publication),shared,new TreeMap<>(known.base()),links));
    if(begin(inputs,shared))return built(inputs);
    var written=new HashSet<>(db.sql("select part from ouf_udp.lot_build_part where visible_hash=:h").param("h",visible)
        .query(UUID.class).list());
    LOG.info("UDP_LOT_BUILD_PARTS lot={} attempt={} parts={} already={}",key.id(),fence,parts.size(),written.size());

    var whole=new LotGraph(bundle,event,JSON.createObjectNode(),elements.columns,index);
    var crossing=new ConcurrentLinkedQueue<Edge>();
    Set<String> epochs=ConcurrentHashMap.newKeySet();
    each(parts,part->{
      var read=read(part);
      var items=new ArrayList<LotGraph.Contribution>(read.size());
      var roots=new HashMap<String,String>();
      for(var e:read){
        var c=e.contribution();
        items.add(new LotGraph.Contribution(index.urban(c.binding(),c.urban()),c.payload(),c.record()));
        roots.put(c.handoff(),e.root());
      }
      var graph=new LotGraph(bundle,event,JSON.createObjectNode(),elements.columns,index);
      graph.part(items,elements.readers);
      graph.objects().values().forEach(elements::properties);
      var observed=items.stream().filter(c->c.payload().has("apiObservation")).toList();
      observed.forEach(c->epochs.add(String.valueOf(ApiObservation.parse(LotIntake.map(c.payload())).epoch())));
      var found=links(graph);
      crossing.addAll(found.outside());
      // A part already written still counts in what the whole must prove.
      if(!written.contains(part.id()))tx.executeWithoutResult(status->{
        guard();
        write(graph,found.inside());
        if(controlled)pending.write(bundle,key.partition(),visible,items,c->elements.csv
            ?CodelistPendingRepository.numbered(CodelistPendingRepository.content(bundle,c.record()),index.number(c.position().ordinal()))
            :roots.get(c.handoff()));
        LotResults.stage(db,key,visible,observed,handoff->Arrays.binarySearch(ordered,handoff));
        db.sql("insert into ouf_udp.lot_build_part(visible_hash,part) values(:h,:part)").param("h",visible).param("part",part.id()).update();
      });
      whole.absorb(graph);
    });
    // Both ends of a link must be there first.
    each(batches(crossing),batch->tx.executeWithoutResult(status->{
      guard();
      edges(batch,Map.of());
    }));
    tx.executeWithoutResult(status->{
      guard();
      stableKeys(index.stableKeys);
    });
    var proofs=whole.conclude(event.get("handoffCount").longValue(),elements.readers,List.of(event.get("outcomeHash"),inputs));
    complete(index,whole.counts(),proofs,epochs);
    return built(inputs);
  }

  // The elements of the lot no longer change. The withdrawals can: read them first, so that one arriving now is noticed.
  private Built built(String inputs){
    String withdrawals=withdrawals(db,key);
    return new Built(visible,inputs,fence,withdrawals,db.sql("""
        select exists(select from ouf_udp.lot_tombstone t join ouf_udp.lot_delivery d on d.candidate_id=:id
          and d.item->>'typeCode'=t.type_code and d.item->>'sourceObjectId'=t.object_id
          where t.partition_id=:p and d.payload->>'operation'='UPSERT')
        """).param("id",key.id()).param("p",key.partition()).query(Boolean.class).single());
  }
  static String withdrawals(JdbcClient db,LotIntake.Scope key){
    return db.sql("""
        select count(*)||' '||coalesce(md5(string_agg(jsonb_build_array(type_code,object_id,seq,handoff_id)::text,'' order by type_code,object_id)),'')
        from ouf_udp.lot_tombstone where partition_id=:p
        """).param("p",key.partition()).query(String.class).single();
  }

  // --- Reading ---

  // All the elements of a row stay together. A link that waits for a value of another row needs the whole lot at once.
  private List<Part> parts(){
    record Place(long ordinal,String handoff){}
    var places=db.sql("select row_ordinal,handoff_id from ouf_udp.lot_delivery where candidate_id=:id order by 1,2")
        .param("id",key.id()).query((rs,i)->new Place(rs.getLong(1),rs.getString(2))).list();
    check(places.size()==elements.event.get("handoffCount").longValue());
    ordered=places.stream().map(Place::handoff).sorted().toArray(String[]::new);
    boolean whole=LotGraph.indivisible(elements.bundle);
    var parts=new ArrayList<Part>();
    var open=new ArrayList<String>();
    long last=-1;
    for(var place:places){
      if(!whole && open.size()>=size && place.ordinal()!=last){
        parts.add(new Part(open.toArray(String[]::new)));
        open.clear();
      }
      open.add(place.handoff());
      last=place.ordinal();
    }
    if(!open.isEmpty())parts.add(new Part(open.toArray(String[]::new)));
    return parts;
  }

  private List<Element> read(Part part){
    var rows=db.sql("""
        select d.item::text,d.payload::text,d.urban_id,d.raw_id,d.row_ref,d.occurrence_key,d.root_id,r.record,r.record_hash
        from ouf_udp.lot_delivery d join ouf_udp.lot_row r on r.candidate_id=d.candidate_id and r.ordinal=d.row_ordinal
        where d.candidate_id=:id and d.handoff_id=any(:h) order by d.handoff_id
        """).param("id",key.id()).param("h",part.handoffs()).query().listOfRows();
    check(rows.size()==part.handoffs().length);
    var records=new HashMap<String,JsonNode>();
    var found=new ArrayList<Element>(rows.size());
    for(var row:rows){
      var p=LotContract.read((String)row.get("payload"));
      elements.delivery(LotContract.read((String)row.get("item")),p,LotIntake.map(p));
      var raw=originals.apply(p);
      check(raw.id().equals(row.get("raw_id")));
      String digest=(String)row.get("record_hash");
      // The elements of a row share its record, nobody modifies it.
      var record=records.computeIfAbsent(digest,k->LotRow.read((String)row.get("record"),k));
      found.add(new Element(elements.contribution(row,p,record,raw,
          ()->LotOccurrence.verifyRow(elements.bundle,p,record,attested)),(String)row.get("root_id")));
    }
    return found;
  }

  /** The stable identities already published for some keys: by the previous generation, and by the other partitions. */
  static Known known(JdbcClient db,LotIntake.Scope key,String baseHash,Set<String> scoped,Set<String> wanted){
    var base=new HashMap<String,UUID>();
    if(baseHash!=null && !scoped.isEmpty())db.sql("""
        select k.key_digest,k.urban_object_id from ouf_udp.lot_known_key k
        where k.visible_hash=:h and k.key_digest=any(:keys) and exists(select from ouf_udp.lot_current g
          join ouf_udp.lot_candidate c on c.id=g.candidate_id
          where g.visible_hash=:h and g.partition_id=:p and c.bundle_ref=:ref)
        """).param("h",baseHash).param("keys",scoped.toArray(String[]::new)).param("p",key.partition()).param("ref",key.ref())
        .query(rs->{base.put(rs.getString(1),rs.getObject(2,UUID.class));});
    var external=new HashMap<String,List<LotGraph.External>>();
    if(!wanted.isEmpty())db.sql("""
        select k.key_digest,k.urban_object_id,k.visible_hash from ouf_udp.lot_current g
        join ouf_udp.lot_candidate c on c.id=g.candidate_id
        join ouf_udp.lot_known_key k on k.visible_hash=g.visible_hash
        where c.bundle_ref=:ref and g.partition_id<>:p and k.key_digest=any(:keys)
        """).param("ref",key.ref()).param("p",key.partition()).param("keys",wanted.toArray(String[]::new))
        .query(rs->{external.computeIfAbsent(rs.getString(1),k->new ArrayList<>())
            .add(new LotGraph.External(rs.getObject(2,UUID.class),rs.getString(3)));});
    return new Known(base,external);
  }

  // --- Writing ---

  /** True when an earlier attempt had already completed the same content. */
  private boolean begin(String inputs,JsonNode shared){
    return Boolean.TRUE.equals(tx.execute(status->{
      check(db.sql("select count(*) from ouf_udp.lot_group where candidate_id=:id and rules is distinct from :rules")
          .param("id",key.id()).param("rules",LotBulk.RULES).query(Integer.class).single()==0);
      db.sql("""
          insert into ouf_udp.lot_generation(visible_hash,candidate_id,partition_id,seq,document)
          values(:h,:id,:p,:seq,jsonb_build_object('format',cast(:format as text))) on conflict do nothing
          """).param("h",visible).param("id",key.id()).param("p",key.partition())
          .param("seq",elements.event.at("/lot/sequenceNo").longValue()).param("format",VERSION).update();
      // Under the lock of the source nothing is being published: all its results up to this position are committed.
      ApiQuarantineService.shareSource(db,key.tenant(),key.source());
      long seen=LotResults.last(db);
      if(db.sql("""
          insert into ouf_udp.lot_build(visible_hash,candidate_id,fence,inputs,shared,results_seen)
          values(:h,:id,:f,:inputs,cast(:shared as jsonb),:seen) on conflict do nothing
          """).param("h",visible).param("id",key.id()).param("f",fence).param("inputs",inputs).param("shared",shared.toString())
          .param("seen",seen).update()==1)return false;
      // Waits for the parts of an earlier attempt still in progress.
      var before=db.sql("select state,inputs from ouf_udp.lot_build where visible_hash=:h and fence<=:f for update")
          .param("h",visible).param("f",fence).query().listOfRows();
      if(before.isEmpty() || "PUBLISHED".equals(before.getFirst().get("state")))throw new Lost();
      boolean same=inputs.equals(before.getFirst().get("inputs"));
      if(same && "COMPLETE".equals(before.getFirst().get("state"))){
        db.sql("update ouf_udp.lot_build set fence=:f where visible_hash=:h").param("f",fence).param("h",visible).update();
        return true;
      }
      // The parts already written decided their results with those seen by the first attempt.
      db.sql("""
          update ouf_udp.lot_build set state='BUILDING',fence=:f,inputs=:inputs,shared=cast(:shared as jsonb),
            results_seen=case when inputs=:inputs then results_seen else :seen end
          where visible_hash=:h
          """).param("f",fence).param("inputs",inputs).param("shared",shared.toString()).param("seen",seen).param("h",visible).update();
      if(!same)for(String table:List.of("lot_build_part","lot_build_result","lot_build_dependency","lot_edge","lot_external_edge","lot_suspended_edge","lot_dependency","lot_stable_key",
          "lot_local_concept","codelist_property_state","lot_object"))
        db.sql("delete from ouf_udp."+table+" where visible_hash=:h").param("h",visible).update();
      return false;
    }));
  }

  private void guard(){
    if(db.sql("select 1 from ouf_udp.lot_build where visible_hash=:h and fence=:f and state='BUILDING' for share")
        .param("h",visible).param("f",fence).query(Integer.class).optional().isEmpty())throw new Lost();
  }

  /** @param outside must wait for the objects of the other parts */
  private record Links(List<Edge> inside,List<Edge> outside){}

  private static Links links(LotGraph graph){
    var objects=graph.objects();
    var dependencies=graph.dependencies();
    var links=new Links(new ArrayList<>(),new ArrayList<>());
    for(var e:graph.edges()){
      var edge=new Edge(UUID.fromString(e.get(0)),e.get(1),UUID.fromString(e.get(2)));
      boolean ready=objects.containsKey(e.get(0)) && objects.containsKey(e.get(2))
          || dependencies.containsKey(e.get(0)) || dependencies.containsKey(e.get(2));
      (ready?links.inside():links.outside()).add(edge);
    }
    return links;
  }

  private void write(LotGraph graph,List<Edge> inside){
    var objects=graph.objects();
    var ids=objects.keySet().toArray(String[]::new);
    db.sql("""
        insert into ouf_udp.lot_object(visible_hash,urban_object_id,revision_id,canonical_type,body)
        select :h,cast(x.id as uuid),cast(x.revision as uuid),x.type,cast(x.body as jsonb)
        from unnest(cast(:id as text[]),cast(:revision as text[]),cast(:type as text[]),cast(:body as text[])) as x(id,revision,type,body)
        on conflict do nothing
        """).param("h",visible).param("id",ids)
        .param("revision",Arrays.stream(ids).map(id->uuid("revision",visible,id).toString()).toArray(String[]::new))
        .param("type",objects.values().stream().map(o->str(o,"classIri")).toArray(String[]::new))
        .param("body",objects.values().stream().map(JsonNode::toString).toArray(String[]::new)).update();
    var lists=graph.localLists();
    if(!lists.isEmpty())db.sql("""
        insert into ouf_udp.lot_local_concept(visible_hash,concept_id,body)
        select :h,x.id,cast(x.body as jsonb) from unnest(cast(:id as text[]),cast(:body as text[])) as x(id,body)
        order by x.id collate "C" on conflict do nothing
        """).param("h",visible).param("id",lists.keySet().toArray(String[]::new))
        .param("body",lists.values().stream().map(JsonNode::toString).toArray(String[]::new)).update();
    var dependencies=graph.dependencies();
    if(!dependencies.isEmpty())db.sql("""
        insert into ouf_udp.lot_dependency(visible_hash,urban_object_id,dependency_hash)
        select :h,cast(x.id as uuid),x.visible from unnest(cast(:id as text[]),cast(:visible as text[])) as x(id,visible)
        order by x.id collate "C" on conflict do nothing
        """).param("h",visible).param("id",dependencies.keySet().toArray(String[]::new))
        .param("visible",dependencies.values().toArray(String[]::new)).update();
    suspended(graph.suspendedEdges());
    edges(inside,dependencies);
  }

  private void suspended(List<Object> edges){
    if(edges.isEmpty())return;
    var batch=JSON.createArrayNode();
    for(var e:edges){
      JsonNode edge=JSON.valueToTree(e);
      batch.addObject().put("id",uuid(hash(edge)).toString()).<com.fasterxml.jackson.databind.node.ObjectNode>set("edge",edge.get("edge"))
          .set("requires",edge.get("requires"));
    }
    db.sql("""
        insert into ouf_udp.lot_suspended_edge(visible_hash,id,edge,requires)
        select :h,x.* from jsonb_to_recordset(cast(:batch as jsonb)) as x(id uuid,edge jsonb,requires jsonb)
        order by x.id on conflict do nothing
        """).param("h",visible).param("batch",batch.toString()).update();
  }

  private void edges(List<Edge> edges,Map<String,String> dependencies){
    var own=new ArrayList<Edge>();
    var external=new ArrayList<Edge>();
    for(var e:edges)(dependencies.containsKey(e.from().toString()) || dependencies.containsKey(e.to().toString())?external:own).add(e);
    if(!own.isEmpty())columns(db.sql("""
        insert into ouf_udp.lot_edge(visible_hash,relationship_id,source_object_id,relation_iri,target_object_id)
        select :h,x.id,x.a,x.iri,x.b from unnest(cast(cast(:id as text[]) as uuid[]),cast(cast(:a as text[]) as uuid[]),
          cast(:iri as text[]),cast(cast(:b as text[]) as uuid[])) as x(id,a,iri,b) on conflict do nothing
        """).param("id",relationships(own)),own).update();
    if(!external.isEmpty())columns(db.sql("""
        insert into ouf_udp.lot_external_edge(visible_hash,relationship_id,dependency_hash,source_object_id,relation_iri,target_object_id)
        select :h,x.id,x.d,x.a,x.iri,x.b from unnest(cast(cast(:id as text[]) as uuid[]),cast(:d as text[]),
          cast(cast(:a as text[]) as uuid[]),cast(:iri as text[]),cast(cast(:b as text[]) as uuid[])) as x(id,d,a,iri,b)
        on conflict do nothing
        """).param("id",relationships(external)).param("d",external.stream().map(e->dependencies.getOrDefault(e.from().toString(),dependencies.get(e.to().toString())))
            .toArray(String[]::new)),external).update();
  }
  private String[] relationships(List<Edge> edges){
    return edges.stream().map(e->uuid("relationship",visible,e.from().toString(),e.iri(),e.to().toString()).toString()).toArray(String[]::new);
  }
  private JdbcClient.StatementSpec columns(JdbcClient.StatementSpec sql,List<Edge> edges){
    return sql.param("h",visible).param("a",edges.stream().map(e->e.from().toString()).toArray(String[]::new))
        .param("iri",edges.stream().map(Edge::iri).toArray(String[]::new))
        .param("b",edges.stream().map(e->e.to().toString()).toArray(String[]::new));
  }

  private static List<List<Edge>> batches(Collection<Edge> edges){
    var all=List.copyOf(edges);
    var batches=new ArrayList<List<Edge>>();
    for(int i=0;i<all.size();i+=EDGES)batches.add(all.subList(i,Math.min(all.size(),i+EDGES)));
    return batches;
  }

  private void stableKeys(Map<String,LotIndex.Stable> keys){
    if(keys.isEmpty())return;
    db.sql("""
        insert into ouf_udp.lot_stable_key(visible_hash,key_digest,binding,urban_object_id)
        select :h,x.k,x.b,cast(x.u as uuid) from unnest(cast(:k as text[]),cast(:b as text[]),cast(:u as text[])) as x(k,b,u)
        on conflict do nothing
        """).param("h",visible).param("k",keys.keySet().toArray(String[]::new))
        .param("b",keys.values().stream().map(LotIndex.Stable::binding).toArray(String[]::new))
        .param("u",keys.values().stream().map(s->s.urban().toString()).toArray(String[]::new)).update();
  }

  // What was written, counted, against what was proven.
  private void complete(LotIndex index,Map<String,Long> counts,Map<String,String> proofs,Set<String> epochs){
    ArrayNode observed=JSON.valueToTree(new TreeSet<>(epochs));
    tx.executeWithoutResult(status->{
      guard();
      var written=db.sql("""
          select (select count(*) from ouf_udp.lot_object where visible_hash=:h) as objects,
            (select count(*) from ouf_udp.lot_edge where visible_hash=:h)
              +(select count(*) from ouf_udp.lot_external_edge where visible_hash=:h) as edges,
            (select count(*) from ouf_udp.lot_stable_key where visible_hash=:h) as keys
          """).param("h",visible).query().singleRow();
      check((Long)written.get("objects")==index.objects() && (Long)written.get("edges")==index.edges()
          && (Long)written.get("keys")==index.stableKeys.size());
      // The objects of a generation never change: the publication only looks whether the generation is still current.
      if(!db.sql("""
          select not exists(select from ouf_udp.lot_dependency d where d.visible_hash=:h and not exists(
            select from ouf_udp.lot_object o where o.visible_hash=d.dependency_hash and o.urban_object_id=d.urban_object_id))
          """).param("h",visible).query(Boolean.class).single())
        throw new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.CONFLICT,"UDP_LOT_DEPENDENCY_CHANGED");
      db.sql("""
          insert into ouf_udp.lot_build_dependency(visible_hash,dependency_hash)
          select distinct visible_hash,dependency_hash from ouf_udp.lot_external_edge where visible_hash=:h
          """).param("h",visible).update();
      db.sql("""
          update ouf_udp.lot_build set state='COMPLETE',objects=:objects,edges=:edges,results=:results,aggregates=cast(:counts as jsonb),
            proofs=cast(:proofs as jsonb),epochs=cast(:epochs as jsonb) where visible_hash=:h
          """).param("objects",index.objects()).param("edges",index.edges())
          .param("results",epochs.isEmpty()?0:ordered.length).param("counts",JSON.valueToTree(counts).toString())
          .param("proofs",JSON.valueToTree(proofs).toString()).param("epochs",observed.toString()).param("h",visible).update();
    });
  }

  // --- Several at a time ---

  /** The first failure stops the others at their next part, and is thrown only when no thread is working any more. */
  private <T> void each(List<T> parts,java.util.function.Consumer<T> work){
    var next=new AtomicInteger();
    var failure=new AtomicReference<Throwable>();
    try(var pool=Executors.newFixedThreadPool(Math.max(1,Math.min(workers,parts.size())),
        Thread.ofPlatform().name("lot-build-",0).daemon().factory())){
      for(int i=0;i<Math.min(workers,parts.size());i++)pool.execute(()->{
        try{
          for(int n=next.getAndIncrement();n<parts.size() && failure.get()==null;n=next.getAndIncrement())work.accept(parts.get(n));
        }catch(Throwable stopped){failure.compareAndSet(null,stopped);}
      });
      pool.shutdown();
      try{
        do alive.run();while(!pool.awaitTermination(POLL_SECONDS,TimeUnit.SECONDS));
      }catch(InterruptedException interrupted){
        Thread.currentThread().interrupt();
        failure.compareAndSet(null,new IllegalStateException("UDP_LOT_BUILD_INTERRUPTED"));
      }catch(RuntimeException lost){failure.compareAndSet(null,lost);}
    }
    if(failure.get() instanceof RuntimeException stopped)throw stopped;
    if(failure.get() instanceof Error stopped)throw stopped;
  }
}
