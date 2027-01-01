package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import org.springframework.jdbc.core.RowCallbackHandler;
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
 *
 * With arrivals the same work begins while the groups of the lot are still being received (LotAhead): the parts are the
 * same, and COMPLETE still means that the whole lot has been read and proven.
 */
final class LotBuild {
  // Part of the inputs: another form of the rows never mixes with the rows of an earlier version.
  private static final String VERSION="ouf.lot-build.v3";
  // A part of long texts has fewer elements.
  private static final long PART_BYTES=4<<20;
  private static final int EDGES=5_000,KEYS=10_000,ROWS=2_000,POLL_SECONDS=15;

  /** The attempt has lost its lot: another worker, a revocation or an expired reservation. Nothing to record. */
  static final class Lost extends RuntimeException {
    Lost(){super("UDP_LOT_ATTEMPT_LOST");}
  }
  /** No group has come for a while: the attempt gives its place back. @param received the groups it has seen */
  static final class Idle extends RuntimeException {
    final int received;
    Idle(int received){
      super("UDP_LOT_ARRIVALS_IDLE",null,false,false);
      this.received=received;
    }
  }
  /** How a lot still arriving is followed. @param workers threads until its last group, then all the others too */
  record Arrivals(int workers,java.time.Duration idle){}
  record Built(String visible,String inputs,long fence,LotLifecycle lifecycle,boolean retired,List<LotReferenceIndex> references){}
  /** @param from the place of its first element among those of the lot @param bytes what its texts take */
  private record Part(long from,Handoffs handoffs,long bytes){
    // The order of the elements is fixed: the ends and the number tell which they are.
    UUID id(){return uuid(handoffs.get(0),handoffs.get(handoffs.size()-1),Integer.toString(handoffs.size()));}
  }
  /** Identifiers of deliveries: 16 bytes each when they are UUID, as those of every producer today. */
  private static final class Handoffs {
    private final long[] ids;
    private final String[] texts;
    Handoffs(List<String> handoffs){
      var ids=new long[2*handoffs.size()];
      for(int i=0;i<handoffs.size() && ids!=null;i++){
        String text=handoffs.get(i);
        UUID id=null;
        if(text.length()==36)try{id=UUID.fromString(text);}catch(IllegalArgumentException other){id=null;}
        if(id==null || !id.toString().equals(text))ids=null;
        else{
          ids[2*i]=id.getMostSignificantBits();
          ids[2*i+1]=id.getLeastSignificantBits();
        }
      }
      this.ids=ids;
      texts=ids==null?handoffs.toArray(String[]::new):null;
    }
    int size(){return ids==null?texts.length:ids.length/2;}
    String get(int i){return ids==null?texts[i]:new UUID(ids[2*i],ids[2*i+1]).toString();}
    String[] all(){
      var all=new String[size()];
      Arrays.setAll(all,this::get);
      return all;
    }
  }
  private record Edge(UUID from,String iri,UUID to){}
  /** Links between parts, 36 bytes each until the objects of all the parts are there. */
  private static final class Crossing {
    private record Batch(long[] ends,int[] relations){}
    private final List<Batch> batches=new ArrayList<>();
    private final List<String> relations=new ArrayList<>();
    private int last=EDGES;
    synchronized void add(Edge edge){
      if(last==EDGES){
        batches.add(new Batch(new long[4*EDGES],new int[EDGES]));
        last=0;
      }
      int relation=relations.indexOf(edge.iri());
      if(relation<0){
        relation=relations.size();
        relations.add(edge.iri());
      }
      var open=batches.getLast();
      open.relations()[last]=relation;
      open.ends()[4*last]=edge.from().getMostSignificantBits();
      open.ends()[4*last+1]=edge.from().getLeastSignificantBits();
      open.ends()[4*last+2]=edge.to().getMostSignificantBits();
      open.ends()[4*last+3]=edge.to().getLeastSignificantBits();
      last++;
    }
    int batches(){return batches.size();}
    List<Edge> batch(int n){
      var batch=batches.get(n);
      var edges=new ArrayList<Edge>(EDGES);
      for(int i=0;i<(n==batches.size()-1?last:EDGES);i++)edges.add(new Edge(new UUID(batch.ends()[4*i],batch.ends()[4*i+1]),
          relations.get(batch.relations()[i]),new UUID(batch.ends()[4*i+2],batch.ends()[4*i+3])));
      return edges;
    }
  }
  private record Element(LotGraph.Contribution contribution,String root){}

  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final CodelistPendingRepository pending;
  private final LotElements elements;
  private final LotIntake.Scope key;
  private List<LotReferenceIndex> references=List.of();
  private final long fence;
  private final int workers,size;
  private final Function<JsonNode,LakeCatalogRepository.LakeObject> originals;
  private final RowHashes attested;
  private final Runnable alive;
  private final Arrivals arrivals;
  private final String visible;
  private int quarantined;
  private long publishable;
  private static final org.slf4j.Logger LOG=org.slf4j.LoggerFactory.getLogger(LotBuild.class);

  /** Where the time of a preparation goes, summed over the threads: with four of them up to four times the clock. */
  private enum Stage {PLACES,READ,VERIFY,IDENTITY,GRAPH,OBJECTS,VALUES,LINKS,KEYS,CLOSE,WAIT}
  private final AtomicLongArray spent=new AtomicLongArray(Stage.values().length);
  private <T> T timed(Stage stage,Supplier<T> work){
    long start=System.nanoTime();
    try{return work.get();}
    finally{spent.addAndGet(stage.ordinal(),System.nanoTime()-start);}
  }
  private void timed(Stage stage,Runnable work){timed(stage,()->{work.run();return null;});}
  private String stages(){
    var text=new StringBuilder();
    for(var stage:Stage.values())text.append(text.isEmpty()?"":" ").append(stage.name().toLowerCase(Locale.ROOT)).append('=')
        .append(spent.get(stage.ordinal())/1_000_000);
    return text.toString();
  }

  /**
   * @param size      elements of a part. The rows are never divided
   * @param originals the verified original of a payload
   * @param attested  the ordered hashes approved for the file, null for an interface
   * @param alive     called now and then by the calling thread, throws when the attempt must stop
   * @param arrivals  null for a lot already closed
   */
  LotBuild(JdbcClient db,TransactionTemplate tx,CodelistPendingRepository pending,LotElements elements,LotIntake.Scope key,long fence,
           int workers,int size,Function<JsonNode,LakeCatalogRepository.LakeObject> originals,RowHashes attested,Runnable alive,Arrivals arrivals){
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
    this.arrivals=arrivals;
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
      LOG.info("UDP_LOT_BUILD_COMPLETE lot={} attempt={} ms={} workers={} {}",key.id(),fence,(System.nanoTime()-start)/1_000_000,workers,stages());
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
    publishable=event.get("handoffCount").longValue();
    if(arrivals==null){
      quarantined=db.sql("select quarantined_rows from ouf_udp.lot_candidate where id=:id")
          .param("id",key.id()).query(Integer.class).single();
      if(quarantined>0)publishable=db.sql("select count(*) from ouf_udp.lot_eligible_delivery where candidate_id=:id")
          .param("id",key.id()).query(Long.class).single();
    }
    var lifecycle=tx.execute(status->LotLifecycle.plan(db,key,event,elements.csv));
    // An element that depends on another row needs the whole lot before its own turn.
    boolean crossing=LotGraph.crossing(bundle);
    check(arrivals==null || !crossing);
    var first=crossing?timed(Stage.PLACES,this::parts):null;
    boolean hasCodes=quarantined>0 || lifecycle.missing() || elements.csv && LotOccurrence.hasCodes(event);
    var index=new LotIndex(urban->uuid("revision",visible,urban.toString()),hasCodes);
    index.versioned=elements.version!=null;
    boolean numbered=controlled && elements.csv;
    if(crossing)each(first,part->room(part,()->timed(Stage.IDENTITY,()->{
      var graph=elements.graph(index);
      positions(part,c->graph.identify(lifecycle.apply(elements.resolve(c))));
    })));
    var before=new Digests(2);
    var identities=new Total();
    var links=new Total();
    if(elements.version==null)timed(Stage.KEYS,()->known(db,key,event.at("/lot/baseVisibleHash").textValue(),index,(digest,urban)->{
      before.update(Digests.Digest.of(digest),(table,at)->{
        table[at]=urban.getMostSignificantBits();
        table[at+1]=urban.getLeastSignificantBits();
      });
      identities.add(digest,urban.toString());
    },(digest,found)->{
      index.available(digest,found);
      links.add(digest,found.urban().toString(),found.visible());
    }));
    index.settle(digest->{
      var urban=new UUID[1];
      before.read(digest,(table,at)->urban[0]=new UUID(table[at],table[at+1]));
      return urban[0];
    });
    var shared=elements.shared();
    // Parts of another size would write again the rows of those already there.
    references=LotReferenceIndex.active(db,key.tenant(),key.partition());
    String originalInputs=hash(List.of(VERSION,lifecycle.digest(),String.valueOf(size),key.ref(),hash(elements.publication),shared,identities.toString(),links.toString(),
        references.stream().map(LotReferenceIndex::id).toList()));
    // An early build may have read a projection before a later group rejected its row.
    if(quarantined>0)originalInputs=hash(List.of(originalInputs,quarantined,publishable,event.get("outcomeHash")));
    String inputs=elements.version==null?originalInputs:hash(List.of(originalInputs,elements.version.candidate));
    if(begin(inputs,shared))return built(inputs,lifecycle);
    // Only for who still has something to write.
    var parts=crossing?first:arrivals==null?timed(Stage.PLACES,this::parts):null;
    if(numbered && arrivals==null)numbers(index);
    var written=new HashSet<>(db.sql("select part from ouf_udp.lot_build_part where visible_hash=:h").param("h",visible)
        .query(UUID.class).list());
    LOG.info("UDP_LOT_BUILD_PARTS lot={} attempt={} parts={} already={}",key.id(),fence,parts==null?"arriving":parts.size(),written.size());

    var whole=elements.graph(index);
    var outside=new Crossing();
    Set<String> epochs=ConcurrentHashMap.newKeySet();
    Consumer<Part> second=part->room(part,()->{
      var read=read(part);
      var items=new ArrayList<LotGraph.Contribution>(read.size());
      var roots=new HashMap<String,String>();
      var places=new HashMap<String,Integer>();
      for(var e:read){
        var c=lifecycle.apply(e.contribution());
        places.put(c.handoff(),items.size());
        items.add(c.resolved(index.urban(c.binding(),c.urban())));
        roots.put(c.handoff(),e.root());
      }
      var graph=elements.graph(index);
      timed(Stage.GRAPH,()->{
        graph.part(items,elements.readers);
        graph.objects().values().forEach(elements::properties);
      });
      var observed=items.stream().filter(c->c.payload().has("apiObservation")).toList();
      observed.forEach(c->epochs.add(String.valueOf(ApiObservation.parse(LotIntake.map(c.payload())).epoch())));
      var found=links(graph);
      found.outside().forEach(outside::add);
      // A part already written still counts in what the whole must prove.
      if(!written.contains(part.id()))tx.executeWithoutResult(status->{
        guard();
        write(graph,found.inside(),part.id());
        if(controlled)timed(Stage.VALUES,()->pending.write(bundle,key.partition(),visible,items.stream().filter(c->!c.excluded()).toList(),c->elements.csv
            ?CodelistPendingRepository.numbered(CodelistPendingRepository.content(bundle,c.record()),index.number(c.position().ordinal()))
            :roots.get(c.handoff())));
        LotResults.stage(db,key,visible,observed,handoff->Math.toIntExact(part.from()+places.get(handoff)));
        db.sql("insert into ouf_udp.lot_build_part(visible_hash,part) values(:h,:part)").param("h",visible).param("part",part.id()).update();
      });
      timed(Stage.GRAPH,()->whole.absorb(graph));
    });
    if(parts!=null)each(parts,second);
    else each(workers,new Arriving(numbered?index:null),second);
    // Both ends of a link must be there first.
    each(java.util.stream.IntStream.range(0,outside.batches()).boxed().toList(),n->tx.executeWithoutResult(status->{
      guard();
      edges(outside.batch(n),Map.of(),null);
    }));
    tx.executeWithoutResult(status->{
      guard();
      timed(Stage.KEYS,()->stableKeys(index));
    });
    // Keep renewing the build claim during a large quarantine scan.
    if(quarantined>0)each(List.of(whole),graph->timed(Stage.CLOSE,()->measureHeld(graph)));
    timed(Stage.CLOSE,()->{
      var proofs=whole.conclude(publishable,elements.readers,List.of(event.get("outcomeHash"),inputs));
      if(whole.hasOpenLinks())finishOpenLinks(db,visible);
      complete(index,whole.counts(),proofs,epochs);
    });
    return built(inputs,lifecycle);
  }

  private Built built(String inputs,LotLifecycle lifecycle){
    // Files have no source deletion events.
    return new Built(visible,inputs,fence,lifecycle,elements.csv && LotLifecycle.forbidden(db,key),references);
  }

  // --- Reading ---

  // The outcome describes the entire acquisition. Measure the held originals too,
  // without admitting their projections to either graph pass or the result feed.
  private void measureHeld(LotGraph whole){
    long[] count={0};
    stream(db,tx,"""
        with held as materialized (select distinct ordinal from ouf_udp.lot_rejection where candidate_id=:id),
        items as (
          select ordinal,item from ouf_udp.lot_rejection where candidate_id=:id
          union all select d.row_ordinal,d.item from ouf_udp.lot_delivery d join held h on h.ordinal=d.row_ordinal
            where d.candidate_id=:id),
        evidence as (select ordinal,jsonb_agg(item) as items from items group by ordinal)
        select r.ordinal,r.group_id,r.record,r.record_hash,e.items::text,c.common->>'acquiredAt'
        from evidence e join ouf_udp.lot_row r on r.candidate_id=:id and r.ordinal=e.ordinal
        join ouf_udp.lot_candidate c on c.id=r.candidate_id
        """,Map.of("id",key.id()),rs->{
          long ordinal=rs.getLong(1);
          String group=rs.getString(2),digest=rs.getString(4);
          var record=LotRow.read(rs.getString(3),digest);
          if(elements.csv)check(attested.proves(ordinal,digest) && elements.included(ordinal,group));
          whole.quarantine(ordinal,record,LotContract.read(rs.getString(5)),rs.getString(6),elements.readers);
          count[0]++;
        });
    check(count[0]==quarantined);
  }

  // All the elements of a row stay together. A link that waits for a value of another row needs the whole lot at once.
  private List<Part> parts(){
    var parts=new ArrayList<Part>();
    var division=new Division(parts::add);
    var sizes=new Sizes(0,Long.MAX_VALUE);
    String deliveries=quarantined>0?"lot_eligible_delivery":"lot_delivery";
    stream(db,tx,"select row_ordinal,handoff_id from ouf_udp."+deliveries+" where candidate_id=:id order by 1,2",
        Map.of("id",key.id()),rs->division.add(rs.getLong(1),rs.getString(2),sizes));
    division.end();
    return parts;
  }

  /** The elements come by row, in order: the same lot is always divided in the same way. */
  private final class Division {
    private final boolean whole=LotGraph.indivisible(elements.bundle);
    private final Consumer<Part> use;
    private List<String> handoffs=new ArrayList<>();
    private long from,row=-1;
    private double bytes;
    Division(Consumer<Part> use){this.use=use;}
    void add(long row,String handoff,Sizes sizes){
      if(row!=this.row){
        double bytes=sizes.row(row);
        if(!whole && (handoffs.size()>=size || this.bytes+bytes>PART_BYTES))close();
        this.bytes+=bytes;
      }
      this.row=row;
      handoffs.add(handoff);
    }
    private void close(){
      if(!handoffs.isEmpty())use.accept(new Part(from,new Handoffs(handoffs),(long)bytes));
      from+=handoffs.size();
      handoffs=new ArrayList<>();
      bytes=0;
    }
    void end(){
      close();
      check(from==publishable);
    }
  }

  /**
   * The parts of a lot whose groups are still being received. The final manifest says which rows each group can bring:
   * those before the first group still missing are all there, and nothing can change them any more. A group that comes late
   * holds back the rows after it, never the result.
   */
  private final class Arriving implements Turn<Part> {
    private static final int LOOK_MILLIS=200,STEP=10_000;
    private final LotIndex numbers;
    private final Division division=new Division(this::ready);
    private final Deque<Part> ready=new ArrayDeque<>();
    private boolean ended,stopped;
    private long from,received=-1,since;
    /** @param numbers tells the equal rows apart, null when nobody needs it */
    Arriving(LotIndex numbers){this.numbers=numbers;}

    private synchronized void ready(Part part){
      ready.add(part);
      notifyAll();
    }
    @Override public synchronized Part next(int thread){
      try{
        while(!stopped && !ended && (thread>=arrivals.workers() || ready.isEmpty()))wait();
      }catch(InterruptedException interrupted){
        Thread.currentThread().interrupt();
        throw new IllegalStateException("UDP_LOT_BUILD_INTERRUPTED");
      }
      return stopped?null:ready.poll();
    }
    @Override public synchronized void stop(){
      stopped=true;
      notifyAll();
    }
    private synchronized void end(){
      ended=true;
      notifyAll();
    }

    /** Numbers the rows from the last one taken to this, excluded, and divides them. */
    private void take(long until){
      tx.executeWithoutResult(status->{
        byKey();
        var range=Map.<String,Object>of("id",key.id(),"from",from,"until",until);
        if(numbers!=null)timed(Stage.IDENTITY,()->{
          var contents=new TreeMap<Long,String>();
          stream(db,tx,"""
              select ordinal,record,record_hash from ouf_udp.lot_row
              where candidate_id=:id and ordinal>=:from and ordinal<:until and record is not null
              """,range,rs->contents.put(rs.getLong(1),content(rs.getString(2),rs.getString(3))));
          numbers.following(contents,rows->Set.copyOf(db.sql("""
              select distinct row_ordinal from ouf_udp.lot_delivery
              where candidate_id=:id and row_ordinal=any(:rows) and jsonb_exists(payload,'codeResolutions')
              """).param("id",key.id()).param("rows",rows.toArray(Long[]::new)).query(Long.class).list()));
        });
        var sizes=new Sizes(from,until);
        timed(Stage.PLACES,()->stream(db,tx,"""
            select row_ordinal,handoff_id from ouf_udp.lot_delivery
            where candidate_id=:id and row_ordinal>=:from and row_ordinal<:until order by 1,2
            """,range,rs->division.add(rs.getLong(1),rs.getString(2),sizes)));
      });
    }

    @Override public boolean look() throws InterruptedException {
      if(ended)return false;
      var groups=db.sql("""
          select min(first_row) filter(where state='DECLARED') as missing,max(last_row)+1 as rows,count(*) filter(where state='RECEIVED') as received
          from ouf_udp.lot_group where candidate_id=:id
          """).param("id",key.id()).query().singleRow();
      var missing=(Long)groups.get("missing");
      long until=missing==null?(Long)groups.get("rows"):missing;
      if(until>from){
        until=Math.min(until,from+STEP);
        take(until);
        from=until;
        return true;
      }
      if(missing==null){
        division.end();
        end();
        return false;
      }
      long now=System.nanoTime();
      if((Long)groups.get("received")!=received){
        received=(Long)groups.get("received");
        since=now;
      }else if(now-since>arrivals.idle().toNanos())throw new Idle(Math.toIntExact(received));
      Thread.sleep(LOOK_MILLIS);
      return true;
    }
  }

  /** What the texts of a row take, in the average of the groups that brought it. The rows are asked in order. */
  private final class Sizes {
    private record Group(long first,long last,double row){}
    private final Deque<Group> next;
    private final List<Group> now=new ArrayList<>();
    /** The rows from the first to the second, excluded. */
    Sizes(long from,long until){
      // The sender writes once in each group what the stored elements repeat.
      next=new ArrayDeque<>(db.sql("""
          select g.first_row,g.last_row,(g.bytes+g.elements::bigint*length(c.common::text))::float8/(g.last_row-g.first_row+1)
          from ouf_udp.lot_group g join ouf_udp.lot_candidate c on c.id=g.candidate_id
          where g.candidate_id=:id and g.state='RECEIVED' and g.last_row>=:from and g.first_row<:until order by g.first_row
          """).param("id",key.id()).param("from",from).param("until",until).query((rs,i)->new Group(rs.getLong(1),rs.getLong(2),rs.getDouble(3))).list());
    }
    double row(long ordinal){
      while(!next.isEmpty() && next.peek().first()<=ordinal)now.add(next.remove());
      now.removeIf(group->group.last()<ordinal);
      return now.stream().mapToDouble(Group::row).sum();
    }
  }

  /**
   * What the first pass needs of the elements: who they are and where they stand, without the proofs of the values.
   * Deliveries and rows never change once written, and the second pass verifies every one of them in full before the lot
   * can be COMPLETE.
   */
  private void positions(Part part,Consumer<LotGraph.Contribution> use){
    var records=new HashMap<String,JsonNode>();
    for(var row:db.sql("""
        select d.urban_id,jsonb_build_object('operation',d.payload->'operation',
          'sourceIdentity',d.payload->'sourceIdentity','lotOccurrence',d.payload->'lotOccurrence')::text as payload,r.record,r.record_hash
        from ouf_udp.lot_delivery d join ouf_udp.lot_row r on r.candidate_id=d.candidate_id and r.ordinal=d.row_ordinal
        where d.candidate_id=:id and d.handoff_id=any(:h) order by d.handoff_id
        """).param("id",key.id()).param("h",part.handoffs().all()).query().listOfRows()){
      var record=records.computeIfAbsent((String)row.get("record_hash"),k->LotRow.read((String)row.get("record"),k));
      // The values of an interface are inside the message of the source, as for the second pass.
      use.accept(new LotGraph.Contribution((UUID)row.get("urban_id"),LotContract.read((String)row.get("payload")),
          elements.csv?record:record.path("properties")));
    }
  }

  /** Numbers the equal rows among those with a controlled value. Few files have any: the elements are read only for them. */
  private void numbers(LotIndex index){
    long rows=db.sql("select coalesce(max(ordinal)+1,0) from ouf_udp.lot_row where candidate_id=:id").param("id",key.id())
        .query(Long.class).single();
    each(java.util.stream.LongStream.rangeClosed(0,(rows-1)/ROWS).boxed().toList(),n->timed(Stage.IDENTITY,()->
      // A redacted row stops the second pass, if it has elements.
      db.sql("""
          select ordinal,record,record_hash from ouf_udp.lot_row
          where candidate_id=:id and ordinal>=:from and ordinal<:to and record is not null
          """).param("id",key.id()).param("from",n*ROWS).param("to",(n+1)*ROWS)
          .query(rs->{index.occurrence(content(rs.getString(2),rs.getString(3)),rs.getLong(1));})));
    timed(Stage.IDENTITY,()->{
      var plain=index.repeated();
      if(!plain.isEmpty()){
        stream(db,tx,"select row_ordinal from ouf_udp.lot_eligible_delivery where candidate_id=:id and jsonb_exists(payload,'codeResolutions')",
            Map.of("id",key.id()),rs->plain.clear(rs.getInt(1)));
        plain.stream().forEach(index::single);
      }
      index.enumerate();
    });
  }

  private String content(String record,String hash){return CodelistPendingRepository.content(elements.bundle,LotRow.read(record,hash));}

  private List<Element> read(Part part){
    var rows=timed(Stage.READ,()->tx.execute(status->{
      byKey();
      return texts(part);
    }));
    check(rows.size()==part.handoffs().size());
    return timed(Stage.VERIFY,()->verified(rows));
  }
  /**
   * What the database knows of the size of these tables is old while a lot arrives and just after, and a plan chosen on it
   * may go through the whole lot for each part: here every element, and its row, can only be found by its own key.
   */
  private List<Map<String,Object>> texts(Part part){
    return db.sql("""
        select d.item::text,d.payload::text,d.urban_id,d.raw_id,d.row_ref,d.occurrence_key,d.root_id,d.source_clock,r.record,r.record_hash
        from unnest(cast(:h as text[])) k(id)
          cross join lateral (select * from ouf_udp.lot_delivery where candidate_id=:id and handoff_id=k.id offset 0) d
          cross join lateral (select * from ouf_udp.lot_row where candidate_id=d.candidate_id and ordinal=d.row_ordinal offset 0) r
        order by d.handoff_id
        """).param("id",key.id()).param("h",part.handoffs().all()).query().listOfRows();
  }
  /** Until the end of the transaction, no table is read whole as long as an index leads to its rows. */
  private void byKey(){db.sql("set local enable_seqscan=off").update();}
  private List<Element> verified(List<Map<String,Object>> rows){
    var records=new HashMap<String,JsonNode>();
    var found=new ArrayList<Element>(rows.size());
    for(int i=0;i<rows.size();i++){
      // Its texts are no longer needed once they are read.
      var row=rows.set(i,null);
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

  /**
   * The stable identities already published for the keys of the lot, some keys at a time.
   * @param base     those of the previous generation
   * @param external those of the other partitions
   */
  static void known(JdbcClient db,LotIntake.Scope key,String baseHash,LotIndex index,BiConsumer<String,UUID> base,
                    BiConsumer<String,LotGraph.External> external){
    var current=db.sql("""
        select g.visible_hash,g.partition_id=:p as own from ouf_udp.lot_current g join ouf_udp.lot_candidate c on c.id=g.candidate_id
        where c.bundle_ref=:ref and (g.partition_id<>:p or g.visible_hash=:h)
        """).param("p",key.partition()).param("ref",key.ref()).param("h",baseHash,java.sql.Types.VARCHAR).query().listOfRows();
    String find="select key_digest,urban_object_id,visible_hash from ouf_udp.lot_known_key where visible_hash=any(:h) and key_digest=any(:keys)";
    for(boolean own:new boolean[]{true,false}){
      var generations=current.stream().filter(g->own==(Boolean)g.get("own")).map(g->(String)g.get("visible_hash")).toArray(String[]::new);
      if(generations.length==0)continue;
      Consumer<List<String>> look=keys->db.sql(find).param("h",generations).param("keys",keys.toArray(String[]::new)).query(rs->{
        var urban=rs.getObject(2,UUID.class);
        if(own)base.accept(rs.getString(1),urban);
        else external.accept(rs.getString(1),new LotGraph.External(urban,rs.getString(3)));
      });
      if(own)index.scoped(KEYS,look);
      else index.wanted(KEYS,look);
    }
  }
  /** The same for the same entries in any order. */
  private static final class Total {
    private final long[] sum=new long[4];
    private long entries;
    void add(String... entry){
      String hash=hash(List.of(entry));
      for(int i=0;i<4;i++)sum[i]+=Long.parseUnsignedLong(hash,hash.length()-64+16*i,hash.length()-48+16*i,16);
      entries++;
    }
    @Override public String toString(){return entries+" "+Arrays.toString(sum);}
  }
  /** Row by row: the driver would otherwise keep the whole answer in memory. */
  static void stream(JdbcClient db,TransactionTemplate tx,String sql,Map<String,Object> parameters,RowCallbackHandler use){
    tx.executeWithoutResult(status->db.sql(sql).withFetchSize(1_000).params(parameters).query(use));
  }

  // --- Writing ---

  /** What an attempt writes, in the order in which it can be removed. */
  static final List<String> TABLES=List.of("lot_build_part","lot_build_result","lot_build_dependency","lot_edge","lot_external_edge",
      "lot_open_link","lot_suspended_edge","lot_dependency","lot_stable_key","lot_local_concept","codelist_property_state","lot_waiting","lot_class",
      "lot_presence","lot_link_class","lot_object");

  /** True when an earlier attempt had already completed the same content. */
  private boolean begin(String inputs,JsonNode shared){
    return Boolean.TRUE.equals(tx.execute(status->{
      check(db.sql("select count(*) from ouf_udp.lot_group where candidate_id=:id and state='RECEIVED' and rules is distinct from :rules")
          .param("id",key.id()).param("rules",LotBulk.RULES).query(Integer.class).single()==0);
      db.sql("""
          insert into ouf_udp.lot_generation(visible_hash,candidate_id,partition_id,seq,document,held_rows)
            values(:h,:id,:p,:seq,jsonb_build_object('format',cast(:format as text)) ||
              case when :ahead then '{"ahead":true}'::jsonb else '{}'::jsonb end,:held) on conflict do nothing
          """).param("h",visible).param("id",key.id()).param("p",key.partition())
          .param("held",LotOccurrence.heldRows(elements.event)+quarantined).param("ahead",arrivals!=null)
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
      if(!same)for(String table:TABLES)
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

  private void write(LotGraph graph,List<Edge> inside,UUID part){
    var classes=timed(Stage.OBJECTS,()->objects(graph));
    var dependencies=graph.dependencies();
    if(!dependencies.isEmpty())db.sql("""
        insert into ouf_udp.lot_dependency(visible_hash,urban_object_id,dependency_hash)
        select :h,cast(x.id as uuid),x.visible from unnest(cast(:id as text[]),cast(:visible as text[])) as x(id,visible)
        order by x.id collate "C" on conflict do nothing
        """).param("h",visible).param("id",dependencies.keySet().toArray(String[]::new))
        .param("visible",dependencies.values().toArray(String[]::new)).update();
    suspended(graph.suspendedEdges());
    openLinks(db,visible,graph.openLinks());
    edges(inside,dependencies,classes);
    if(classes!=null)classes.write(db,visible,part);
  }

  private LotClasses objects(LotGraph graph){
    var objects=graph.objects();
    var ids=objects.keySet().toArray(String[]::new);
    // Only the table of a file is read as a whole.
    var classes=elements.csv?new LotClasses(elements.bundle.get("include"),objects):null;
    var added=db.sql("""
        insert into ouf_udp.lot_object(visible_hash,urban_object_id,revision_id,canonical_type,body,class)
        select :h,cast(x.id as uuid),cast(x.revision as uuid),x.type,cast(x.body as jsonb),cast(x.class as uuid)
        from unnest(cast(:id as text[]),cast(:revision as text[]),cast(:type as text[]),cast(:body as text[]),cast(:class as text[]))
          as x(id,revision,type,body,class)
        on conflict do nothing returning urban_object_id::text
        """).param("h",visible).param("id",ids)
        .param("revision",Arrays.stream(ids).map(id->uuid("revision",visible,id).toString()).toArray(String[]::new))
        .param("type",objects.values().stream().map(o->str(o,"classIri")).toArray(String[]::new))
        .param("body",objects.values().stream().map(JsonNode::toString).toArray(String[]::new))
        .param("class",Arrays.stream(ids).map(id->classes==null?null:classes.of(id)).toArray(String[]::new)).query(String.class).list();
    if(!references.isEmpty()){
      var fresh=new LinkedHashMap<String,JsonNode>();
      added.forEach(id->fresh.put(id,objects.get(id)));
      LotReferenceIndex.write(db,key.partition(),visible,references,fresh);
    }
    if(classes!=null)added.forEach(classes::add);
    var lists=graph.localLists();
    if(!lists.isEmpty())db.sql("""
        insert into ouf_udp.lot_local_concept(visible_hash,concept_id,body)
        select :h,x.id,cast(x.body as jsonb) from unnest(cast(:id as text[]),cast(:body as text[])) as x(id,body)
        order by x.id collate "C" on conflict do nothing
        """).param("h",visible).param("id",lists.keySet().toArray(String[]::new))
        .param("body",lists.values().stream().map(JsonNode::toString).toArray(String[]::new)).update();
    return classes;
  }

  static void openLinks(JdbcClient db,String visible,JsonNode links){
    if(links.isEmpty())return;
    db.sql("""
        insert into ouf_udp.lot_open_link(visible_hash,origin,relation_iri,direction,key_hash,link_hash)
        select :h,x.origin,x.relation,x.direction,x.fingerprint,
          sha256(convert_to(jsonb_build_array(x.origin,x.relation,x.direction,x.fingerprint)::text,'UTF8'))
        from jsonb_to_recordset(cast(:links as jsonb)) as x(origin uuid,relation text,direction text,fingerprint text)
        order by 6 on conflict do nothing
        """).param("h",visible).param("links",links.toString()).update();
  }

  static void finishOpenLinks(JdbcClient db,String visible){
    db.sql("analyze ouf_udp.lot_open_link").update();
    // An origin can be owned by another part. Check it after all objects have been written.
    check(db.sql("""
        select not exists(select from ouf_udp.lot_open_link l where l.visible_hash=:h and not exists(
          select from ouf_udp.lot_object o where o.visible_hash=l.visible_hash and o.urban_object_id=l.origin))
        """).param("h",visible).query(Boolean.class).single());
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

  /** @param classes of the part, null for the links between two parts */
  private void edges(List<Edge> edges,Map<String,String> dependencies,LotClasses classes){
    timed(Stage.LINKS,()->insert(edges,dependencies,classes));
  }
  private void insert(List<Edge> edges,Map<String,String> dependencies,LotClasses classes){
    var own=new ArrayList<Edge>();
    var external=new ArrayList<Edge>();
    for(var e:edges)(dependencies.containsKey(e.from().toString()) || dependencies.containsKey(e.to().toString())?external:own).add(e);
    String insert="""
        insert into ouf_udp.lot_edge(visible_hash,relationship_id,source_object_id,relation_iri,target_object_id)
        select :h,x.id,x.a,x.iri,x.b from unnest(cast(cast(:id as text[]) as uuid[]),cast(cast(:a as text[]) as uuid[]),
          cast(:iri as text[]),cast(cast(:b as text[]) as uuid[])) as x(id,a,iri,b) on conflict do nothing
        returning source_object_id::text a,relation_iri iri,target_object_id::text b
        """;
    if(!own.isEmpty() && classes!=null)columns(db.sql(insert).param("id",relationships(own)),own)
        .query(rs->{classes.link(rs.getString(1),rs.getString(2),rs.getString(3));});
    else if(!own.isEmpty())columns(db.sql("with added as ("+insert+"""
        )
        insert into ouf_udp.lot_link_class(visible_hash,part,source_class,relation_iri,target_class,links)
        select :h,gen_random_uuid(),x.class,added.iri,y.class,count(*) from added
        join ouf_udp.lot_object x on x.visible_hash=:h and x.urban_object_id=added.a::uuid and x.class is not null
        join ouf_udp.lot_object y on y.visible_hash=:h and y.urban_object_id=added.b::uuid and y.class is not null
        group by x.class,added.iri,y.class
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

  private void stableKeys(LotIndex index){
    var keys=new ArrayList<String>();
    var bindings=new ArrayList<String>();
    var objects=new ArrayList<String>();
    Runnable write=()->{
      if(!keys.isEmpty())stableKeys(keys,bindings,objects);
      for(var column:List.of(keys,bindings,objects))column.clear();
    };
    index.stable((key,binding,urban)->{
      keys.add(key);
      bindings.add(binding);
      objects.add(urban.toString());
      if(keys.size()==KEYS)write.run();
    });
    write.run();
  }
  private void stableKeys(List<String> keys,List<String> bindings,List<String> objects){
    db.sql("""
        insert into ouf_udp.lot_stable_key(visible_hash,key_digest,binding,urban_object_id)
        select :h,x.k,x.b,cast(x.u as uuid) from unnest(cast(:k as text[]),cast(:b as text[]),cast(:u as text[])) as x(k,b,u)
        on conflict do nothing
        """).param("h",visible).param("k",keys.toArray(String[]::new)).param("b",bindings.toArray(String[]::new))
        .param("u",objects.toArray(String[]::new)).update();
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
          && (Long)written.get("keys")==index.stable());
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
      LotClasses.waiting(db,visible);
      LotClasses.close(db,visible);
      db.sql("""
          update ouf_udp.lot_build set state='COMPLETE',objects=:objects,edges=:edges,results=:results,aggregates=cast(:counts as jsonb),
            proofs=cast(:proofs as jsonb),epochs=cast(:epochs as jsonb) where visible_hash=:h
          """).param("objects",index.objects()).param("edges",index.edges())
          .param("results",epochs.isEmpty()?0:publishable).param("counts",JSON.valueToTree(counts).toString())
          .param("proofs",JSON.valueToTree(proofs).toString()).param("epochs",observed.toString()).param("h",visible).update();
    });
  }

  // --- Several at a time ---

  /** How many parts are in memory together depends on what they take, and not only on how many threads there are. */
  private static final class Room {
    // A text becomes nodes, objects and columns to write. Measured: 12 to 16 times its bytes, for some seconds.
    private static final int TIMES=16;
    private static final int KILOBYTES=(int)Math.min(Integer.MAX_VALUE,Runtime.getRuntime().maxMemory()/6>>10);
    // One for all the lots: another one can be prepared while this is arriving.
    static final Room ONLY=new Room();
    private final Semaphore free=new Semaphore(KILOBYTES,true);
    /** A part that would not fit even alone works alone. */
    int enter(Part part){
      int needed=(int)Math.min(KILOBYTES,(part.bytes()*TIMES>>10)+1);
      free.acquireUninterruptibly(needed);
      return needed;
    }
  }
  private void room(Part part,Runnable work){
    int taken=timed(Stage.WAIT,()->Room.ONLY.enter(part));
    try{work.run();}
    finally{Room.ONLY.free.release(taken);}
  }

  /** Who gives the parts to the threads. */
  private interface Turn<T> {
    /** The next part for this thread, from 0. It may wait. Null when there are no more. */
    T next(int thread);
    /** Called again and again by the calling thread, as long as it finds that other parts may come. */
    default boolean look() throws InterruptedException {return false;}
    /** From now on nobody waits. */
    default void stop(){}
  }
  private <T> void each(List<T> parts,Consumer<T> work){
    var next=new AtomicInteger();
    each(Math.min(workers,parts.size()),thread->{
      int n=next.getAndIncrement();
      return n<parts.size()?parts.get(n):null;
    },work);
  }

  /** The first failure stops the others at their next part, and is thrown only when no thread is working any more. */
  private <T> void each(int threads,Turn<T> turn,Consumer<T> work){
    var failure=new AtomicReference<Throwable>();
    try(var pool=Executors.newFixedThreadPool(Math.max(1,threads),Thread.ofPlatform().name("lot-build-",0).daemon().factory())){
      for(int i=0;i<threads;i++){
        int thread=i;
        pool.execute(()->{
          try{
            for(T part=turn.next(thread);part!=null && failure.get()==null;part=turn.next(thread))work.accept(part);
          }catch(Throwable stopped){
            failure.compareAndSet(null,stopped);
            turn.stop();
          }
        });
      }
      pool.shutdown();
      try{
        do alive.run();while(failure.get()==null && turn.look() || !pool.awaitTermination(POLL_SECONDS,TimeUnit.SECONDS));
      }catch(InterruptedException interrupted){
        Thread.currentThread().interrupt();
        failure.compareAndSet(null,new IllegalStateException("UDP_LOT_BUILD_INTERRUPTED"));
      }catch(RuntimeException lost){failure.compareAndSet(null,lost);
      }finally{turn.stop();}
    }
    if(failure.get() instanceof RuntimeException stopped)throw stopped;
    if(failure.get() instanceof Error stopped)throw stopped;
  }
}
