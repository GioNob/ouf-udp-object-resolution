package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotBulkContractTest.canonical;
import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Everything a reader, or the recovery of a value, can see of one lot. Two loads of the same rows differ only in random
 * identifiers and in the reference to the original: here an object is named by its handoff and a revision by its object.
 */
final class LotVisible {
  private static final String CAPABILITIES="urban.object.search urban.object.read urban.object.history.read lineage.object.read "
      +"lineage.property.read lineage.raw.read urban.relationship.read urban.object.related_search urban.geometry.read";
  static final ServingAuthorizationContext READER=new ServingAuthorizationContext("HUMAN","reader",LotRuntimeTest.TENANT,
      Set.of(CAPABILITIES.split(" ")),Set.of("OPEN","RESTRICTED"),"d","r");
  private final JdbcClient db;
  private final String candidate,visible;
  private final Map<String,String> names=new HashMap<>();

  private LotVisible(JdbcClient db,String candidate){
    this.db=db;
    this.candidate=candidate;
    visible=db.sql("select visible_hash from ouf_udp.lot_generation where candidate_id=:c").param("c",candidate).query(String.class).single();
    names.put(visible,"VISIBLE");
    db.sql("""
        select ouf_udp.read_hash(visible_hash,read_number,null) from ouf_udp.lot_partition where visible_hash=:v
        """).param("v",visible).query(String.class).optional().ifPresent(shown->names.put(shown,"VISIBLE"));
    names.put(candidate,"CANDIDATE");
    db.sql("select handoff_id,urban_id::text,item->>'sourceObjectId' from ouf_udp.lot_delivery where candidate_id=:c").param("c",candidate)
        .query(rs->{
          names.put(rs.getString(2),"object:"+rs.getString(1));
          // An occurrence is named after its lot, which names the version it replaces.
          if(rs.getString(3).startsWith("sha256:"))names.put(rs.getString(3),"occurrence:"+rs.getString(1));
        });
    // A row of an interface keeps the identity its object already had.
    db.sql("""
        select f.handoff_id,f.urban_object_id::text from ouf_udp.lot_result f join ouf_udp.lot_delivery d using(candidate_id,handoff_id)
        where f.candidate_id=:c and f.urban_object_id is not null and d.source_clock is not null order by f.handoff_id
        """).param("c",candidate).query(rs->{names.putIfAbsent(rs.getString(2),"object:"+rs.getString(1));});
    db.sql("select revision_id::text,urban_object_id::text from ouf_udp.lot_object where visible_hash=:v").param("v",visible)
        .query(rs->{names.put(rs.getString(1),"revision of "+names.getOrDefault(rs.getString(2),rs.getString(2)));});
  }

  /** Sorted rows by view. The search is included for a file, when a selector is given. */
  static Map<String,List<String>> of(JdbcClient db,String candidate,JsonNode selector){
    var v=new LotVisible(db,candidate);
    var out=new LinkedHashMap<String,List<String>>();
    out.put("objects",v.rows("""
        select jsonb_build_array(urban_object_id,canonical_type,seq,source_id,run_id,bundle_ref,body,revision_id)::text
        from ouf_udp.codelist_visible_object where visible_hash=:v"""));
    out.put("history",v.rows("""
        select jsonb_build_array(urban_object_id,canonical_type,revision,body,revision_id)::text
        from ouf_udp.codelist_object_history where visible_hash=:v"""));
    out.put("edges",v.rows("""
        select jsonb_build_array(source_object_id,relation_iri,target_object_id)::text from ouf_udp.lot_edge where visible_hash=:v"""));
    out.put("recovered edges",v.rows("""
        select jsonb_build_array(source_object_id,relation_iri,target_object_id)::text from ouf_udp.codelist_visible_edge where visible_hash=:v"""));
    out.put("references",v.rows("""
        select jsonb_build_array(source_object_id,relation_iri,target_object_id)::text from ouf_udp.lot_link where visible_hash=:v"""));
    out.put("values",v.rows("""
        select jsonb_build_array(s.urban_id,s.handoff_id,s.field,s.iri,s.family,s.path,s.context,s.proof,s.row_key is null,
          o.status,o.reason,o.checked_hash,o.question_version,o.pending_id is null,o.decision_id,o.version)::text
        from ouf_udp.codelist_property_state s left join ouf_udp.codelist_pending_occurrence o on o.property_id=s.id
        where s.visible_hash=:v"""));
    out.put("results",v.rows("""
        select jsonb_build_array(f.handoff_id,f.source_object_id,f.revision,f.outcome,f.urban_object_id)::text
        from ouf_udp.lot_result f join ouf_udp.lot_generation g on g.visible_hash=:v
        join ouf_udp.lot_delivery d on d.handoff_id=f.handoff_id and d.candidate_id=g.candidate_id"""));
    v.serving(out,selector);
    return out;
  }

  private List<String> rows(String sql){
    return db.sql(sql).param("v",visible).query(String.class).list().stream().map(this::named).sorted().toList();
  }

  private String named(String text){
    var out=new StringBuilder();
    int from=0;
    var ids=java.util.regex.Pattern.compile("lake://[0-9a-f-]{36}|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}|(?:sha256:)?[0-9a-f]{64}").matcher(text);
    while(ids.find()){
      String id=ids.group();
      out.append(text,from,ids.start()).append(id.startsWith("lake:")?"ORIGINAL":names.getOrDefault(id,id));
      from=ids.end();
    }
    // The keys of an object follow its random identifiers: write them again in order.
    return canonical(LotServing.stored(out.append(text.substring(from)).toString()));
  }

  private void serving(Map<String,List<String>> out,JsonNode selector){
    var lots=LotHeadPostgresTest.serving(db);
    lots.linksChoice=true;
    lots.csvMaxRows=1_000_000;
    var read=new ArrayList<String>();
    for(var id:db.sql("select urban_object_id from ouf_udp.lot_object where visible_hash=:v order by 1 limit 200").param("v",visible)
        .query(UUID.class).list()){
      var row=lots.current(id,READER).orElseThrow();
      var shown=lots.project(row,"urban.object.read",READER);
      read.add(text(shown));
      // An object of a file without a property of its own is only the end of a link.
      if(shown==null)continue;
      read.add(text(lots.lineage(row,null,READER)));
      for(boolean inbound:List.of(true,false)){
        var edges=lots.relationships(row,inbound,null,50,READER).items().stream()
            .map(e->List.of(e.get("source_object_id"),e.get("relation_iri"),e.get("target_object_id"))).map(this::text).sorted().toList();
        read.add(id(id)+(inbound?" in ":" out ")+edges);
      }
    }
    Collections.sort(read);
    out.put("read",read);
    if(selector==null)return;
    out.put("receipt",List.of(text(lots.csvReceipt(selector,READER))));
    var pages=new ArrayList<String>();
    ObjectNode request=((ObjectNode)selector.deepCopy()).put("contract","ouf.published-data.v1").put("pageSize",50);
    request.remove("limit");
    for(;;){
      var page=lots.published(request,READER);
      pages.add("columns "+page.columns()+" count "+page.count());
      page.items().forEach(item->pages.add(text(item)));
      if(page.nextCursor()==null)break;
      request.put("cursor",page.nextCursor());
    }
    out.put("published",pages.stream().distinct().sorted().toList());
    request.put("contract",CsvLinks.CONTRACT).remove("cursor");
    var linked=new ArrayList<String>();
    for(;;){
      var page=(ObjectNode)lots.publishedV2(request,READER);
      var next=page.remove("nextCursor");
      page.withArray("items").forEach(item->linked.add(text(item)));
      page.remove("items");
      linked.add(text(page));
      if(next.isNull())break;
      request.set("cursor",next);
    }
    out.put("linked",linked.stream().distinct().sorted().toList());
    out.put("links",List.of(text(lots.relatedCount(selector,READER))));
  }

  private String id(UUID id){return names.getOrDefault(id.toString(),id.toString());}
  private String text(Object value){
    try{return named(JSON.writeValueAsString(JSON.valueToTree(value)));}
    catch(com.fasterxml.jackson.core.JsonProcessingException failure){throw new AssertionError(failure);}
  }

  /** Forgets every lot and keeps the installed configurations, so that the same rows can be loaded again another way. */
  static void forget(JdbcClient db,org.springframework.transaction.support.TransactionTemplate tx){
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      for(String table:db.sql("""
          select c.relname from pg_class c join pg_namespace n on n.oid=c.relnamespace where n.nspname='ouf_udp' and c.relkind='r'
            and (c.relname in ('lot_partition','lot_candidate','lot_delivery','lot_generation','lot_object','lot_edge','lot_reference',
                  'lot_kept','lot_kept_object','lot_model_warning',
                  'lot_final','lot_tombstone','lot_hidden','lot_source_event','lot_group','lot_row','lot_original','lot_rejection','lot_stable_key','lot_local_concept','lot_dependency','lot_open_link','lot_suspended_edge','lot_external_edge','lot_availability','lot_csv_manifest','codelist_property_state','codelist_pending',
                'codelist_pending_occurrence','lot_question_work','lot_class','lot_presence','lot_link_class','lot_waiting','lot_ahead','publication_visibility') or c.relname like 'lot\\_build%')
          """).query(String.class).list())db.sql("delete from ouf_udp."+table).update();
    });
  }
}
