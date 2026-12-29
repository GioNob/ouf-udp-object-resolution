package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotPromotion.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.sql.Types;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

/** Stage only immutable inputs. A batch has no authority until publication
 * attaches it under both the candidate and the current rule fences. */
record LotReferencePreparation(JdbcClient db,TransactionTemplate tx) {
  // A non-bulk rebuild can allocate new revision IDs for the same column
  // inputs. Bind the checkpoint to exactly what the index consumes. The
  // publication still verifies the full document independently.
  static String inputs(JsonNode document){
    var objects=new TreeMap<String,String>();
    document.path("objects").properties().forEach(entry->{
      var body=entry.getValue();
      var input=JSON.createArrayNode().add(body.get("handoffId")).add(LotReferenceIndex.inputs(body));
      objects.put(entry.getKey(),HistoricalContractCatalog.hash(input.toString()));
    });
    return hash(objects);
  }

  private record Batch(String id,String previous,List<LotReferenceIndex> indexes){}
  private Batch batch(Claim claim,Prepared prepared){
    var key=claim.scope();
    var indexes=LotReferenceIndex.active(db,key.tenant(),key.partition());
    if(prepared.built()!=null && !indexes.equals(prepared.built().references()))throw changed();
    boolean carry=prepared.lifecycle().carries() || prepared.version()!=null
        && (prepared.version().version.at("/confirmedCounts/kept").asInt()>0
        || claim.bulk() && claim.event().at("/lot/baseVisibleHash").isTextual() && db.sql("""
            select exists(select from ouf_udp.lot_rejection where candidate_id=:id)
            """).param("id",key.id()).query(Boolean.class).single());
    if(indexes.isEmpty() || claim.bulk() && !carry)return null;
    String previous=carry?str(claim.event().path("lot"),"baseVisibleHash"):null;
    long revision=previous==null?0:db.sql("select revision from ouf_udp.lot_reference_epoch where visible_hash=:h")
        .param("h",previous).query(Long.class).optional().orElse(0L);
    String id=hash(Arrays.asList("references-v2",key.id(),LotBuild.visible(claim.event()),previous,revision,
        prepared.referenceInputs(),indexes.stream().map(LotReferenceIndex::id).toList()));
    return new Batch(id,previous,indexes);
  }

  private static ResponseStatusException changed(){
    return new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_REFERENCE_CHANGED");
  }

  void prepare(Claim claim,Prepared prepared,Runnable renew){
    var batch=batch(claim,prepared);
    if(batch==null)return;
    var ids=new ArrayList<String>();
    if(!claim.bulk())prepared.document().get("objects").fieldNames().forEachRemaining(ids::add);
    Collections.sort(ids);
    db.sql("insert into ouf_udp.lot_reference_batch(batch,candidate_id) values(:b,:c) on conflict do nothing")
        .param("b",batch.id).param("c",claim.scope().id()).update();
    while(!Boolean.TRUE.equals(tx.execute(status->page(claim,prepared,batch,ids))))renew.run();
  }

  private boolean page(Claim claim,Prepared prepared,Batch batch,List<String> ids){
    var cursor=db.sql("""
        select fresh,last_kept,complete from ouf_udp.lot_reference_batch where batch=:b for update
        """).param("b",batch.id).query().singleRow();
    if(Boolean.TRUE.equals(cursor.get("complete")))return true;
    int offset=(Integer)cursor.get("fresh");
    UUID after=(UUID)cursor.get("last_kept");
    var objects=new LinkedHashMap<String,JsonNode>();
    boolean complete;
    if(offset<ids.size()){
      int end=Math.min(ids.size(),offset+LotReferenceIndex.BLOCK);
      for(String id:ids.subList(offset,end))objects.put(id,prepared.document().get("objects").get(id));
      offset=end;
      complete=end==ids.size() && batch.previous==null;
    }else if(batch.previous!=null){
      // A predecessor may supply kept rows. Restrict it to this tenant and partition.
      // Only a handoff actually carried by the final composition can be read.
      db.sql("""
          select o.urban_object_id::text,o.reference_input::text from ouf_udp.lot_reference_input o
          where o.visible_hash=:old and (cast(:after as uuid) is null or o.urban_object_id>:after)
            and exists(select from ouf_udp.lot_current c where c.visible_hash=:old and c.tenant_id=:t and c.partition_id=:p)
          order by o.urban_object_id limit :limit
          """).param("old",batch.previous).param("after",after,Types.OTHER)
          .param("t",claim.scope().tenant()).param("p",claim.scope().partition()).param("limit",LotReferenceIndex.BLOCK)
          .query(rs->{objects.put(rs.getString(1),LotServing.stored(rs.getString(2)));});
      complete=objects.size()<LotReferenceIndex.BLOCK;
      if(!objects.isEmpty())after=UUID.fromString(objects.lastEntry().getKey());
      // Same transaction and keyset cursor as the predecessor's base inputs.
      LotReferenceIndex.projected(db,claim.scope().partition(),batch.previous,batch.indexes,
          objects.keySet().stream().map(UUID::fromString).toList(),batch.id);
    }else complete=true;
    LotReferenceIndex.write(db,claim.scope().partition(),batch.id,batch.indexes,objects,true);
    if(db.sql("""
        update ouf_udp.lot_reference_batch b set fresh=:offset,last_kept=:last,complete=:complete
        where batch=:b and exists(select from ouf_udp.lot_candidate c where c.id=b.candidate_id and c.fence=:f
          and c.state='READY' and c.due>clock_timestamp())
          and (cast(:old as text) is null or exists(select from ouf_udp.lot_current g where g.visible_hash=:old
            and g.partition_id=:p and g.tenant_id=:t))
        """).param("b",batch.id).param("offset",offset).param("last",after,Types.OTHER)
        .param("complete",complete).param("f",claim.fence()).param("old",batch.previous,Types.VARCHAR)
        .param("p",claim.scope().partition()).param("t",claim.scope().tenant()).update()!=1)throw changed();
    return complete;
  }

  // Neither a concurrent installation nor a late recovery should consume
  // the proof waiting on a lock. Retry under a fresh reservation instead.
  String fence(Claim claim,Prepared prepared){
    if(!db.sql("select pg_try_advisory_xact_lock_shared("+LotReferenceInstallation.LOCK+")")
        .param("tenant",claim.scope().tenant()).query(Boolean.class).single())throw changed();
    var previous=claim.event().at("/lot/baseVisibleHash").textValue();
    if(previous!=null && !db.sql("select pg_try_advisory_xact_lock("+LotReferenceIndex.INPUT_LOCK+")")
        .param("h",previous).query(Boolean.class).single())throw changed();
    var batch=batch(claim,prepared);
    if(batch==null)return null;
    return db.sql("""
        select batch from ouf_udp.lot_reference_batch where batch=:b and candidate_id=:c and complete
        """).param("b",batch.id).param("c",claim.scope().id()).query(String.class).optional()
        .orElseThrow(LotReferencePreparation::changed);
  }

  void publish(Claim claim,String batch,String visible){
    if(batch==null)return;
    if(db.sql("""
        insert into ouf_udp.lot_reference_publication(visible_hash,batch)
        select :h,batch from ouf_udp.lot_reference_batch where batch=:b and candidate_id=:c and complete
        """).param("h",visible).param("b",batch).param("c",claim.scope().id()).update()!=1)throw changed();
  }
}
