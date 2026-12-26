package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.OpenDataTable.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.*;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** One read-only snapshot for originals, resolved values, edges and the 512 labels. */
@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class OpenDataRows {
  final TransactionTemplate snapshot;
  final OpenDataState state;
  private final LotContract contract;
  private final LakeCatalogRepository catalog;
  private final HandoffIntakeService intake;

  OpenDataRows(TransactionTemplate tx,OpenDataState state,LotContract contract,LakeCatalogRepository catalog,HandoffIntakeService intake){
    snapshot=new TransactionTemplate(Objects.requireNonNull(tx.getTransactionManager()));
    snapshot.setReadOnly(true);
    snapshot.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
    snapshot.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    this.state=state;
    this.contract=contract;
    this.catalog=catalog;
    this.intake=intake;
  }

  private static OpenDataRule.Key key(JsonNode leaf){
    var target=leaf.get("target");
    return new OpenDataRule.Key(str(target,"node"),str(target,"propertyIri"));
  }

  OpenDataTable table(OpenDataSource source){
    var mapping=source.data().mapping();
    var readers=contract.readers(mapping);
    var vocabularies=new HashMap<OpenDataRule.Key,Vocabulary>();
    for(var leaf:mapping.path("include"))if(CodelistValueVerifier.controlled(leaf)){
      var reader=readers.get(str(leaf,"field"));
      if(reader==null)throw new IllegalStateException("UDP_VOCABULARY_UNAVAILABLE");
      if(CodelistV2.leaf(leaf)){
        vocabularies.put(key(leaf),iri->reader.entries(index->{
          var item=index.concept(iri);
          if(item==null)return null;
          var period=item.item().period();
          return Entry.official(item.data(),period==null?null:period.until());
        }));
      }else vocabularies.put(key(leaf),iri->{
        var item=reader.concept(iri);
        if(item==null)return null;
        var until=item.at("/validity/until").textValue();
        return Entry.official(item,until==null?null:LocalDate.parse(until));
      });
    }
    return OpenDataTable.from(mapping,source.visibility().open(),vocabularies);
  }

  private record Vertex(Map<String,Object> row,JsonNode body){
    UUID id(){return (UUID)row.get("urban_object_id");}
  }
  private record Visit(UUID root,LotOverview.Position position,UUID object){}

  Iterable<Row> rows(OpenDataSource source,OpenDataSelection selection,UUID start,ServingAuthorizationContext viewer){
    return ()->new Iterator<>(){
      UUID after=start;
      Iterator<Row> current=Collections.emptyIterator();
      boolean end;
      final Map<UUID,Boolean> published=new HashMap<>();
      @Override public boolean hasNext(){
        if(!end && !current.hasNext()){
          var page=page(source,selection,after,viewer);
          published(source,selection,page,published);
          end=page.size()<state.lots.roots;
          if(!page.isEmpty())after=page.getLast().id();
          current=page.stream().map(row->reachable(row,published)).iterator();
        }
        return current.hasNext();
      }
      @Override public Row next(){
        if(!hasNext())throw new NoSuchElementException();
        return current.next();
      }
    };
  }

  private static final String VERTICES="""
      select v.urban_object_id,v.canonical_type,v.revision_id current_revision_id,
        v.source_id _policy_source,v.run_id _policy_job,v.body::text lot_body,v.visible_hash
      from ouf_udp.codelist_visible_object v
      where v.visible_hash=:h and v.urban_object_id=any(:ids)
      order by v.urban_object_id
      """;
  private Map<UUID,Vertex> vertices(String h,Collection<UUID> ids){
    var result=new LinkedHashMap<UUID,Vertex>();
    for(var row:state.db.sql(VERTICES).param("h",h).param("ids",ids.toArray(UUID[]::new)).query().listOfRows()){
      var v=new Vertex(row,LotServing.stored((String)row.get("lot_body")));
      result.put(v.id(),v);
    }
    if(result.size()!=ids.size())throw LotServing.invisible();
    return result;
  }

  private List<Row> page(OpenDataSource source,OpenDataSelection selection,UUID after,ServingAuthorizationContext viewer){
    var h=source.generation().visibleHash();
    var ids=state.db.sql("""
        select urban_object_id from ouf_udp.open_data_root where visible_hash=:h and type_code=:type
        and (cast(:after as uuid) is null or urban_object_id>:after)
        order by urban_object_id limit :limit
        """).param("h",h).param("type",str(source.selector(),"canonicalType")).param("after",after,java.sql.Types.OTHER)
        .param("limit",state.lots.roots).query(UUID.class).list();
    return ids.isEmpty()?List.of():load(source,selection,ids,viewer);
  }

  private static final int KNOWN=50_000;
  /** A link may lead to another row of the table: it leaves only if that row leaves too. The decision on
   * a row looks at all its cells and never at those of others, so one more reading is enough. */
  private void published(OpenDataSource source,OpenDataSelection selection,List<Row> page,Map<UUID,Boolean> known){
    var others=new LinkedHashSet<UUID>();
    for(var row:page)for(var link:row.links())if(link.row())others.add(link.to());
    if(known.size()>KNOWN)known.clear();
    for(var row:page)if(others.contains(row.id()))known.computeIfAbsent(row.id(),id->file(selection,row));
    others.removeAll(known.keySet());
    var ids=List.copyOf(others);
    for(int i=0;i<ids.size();i+=state.lots.roots)
      for(var row:load(source,selection,ids.subList(i,Math.min(i+state.lots.roots,ids.size())),null))
        known.put(row.id(),file(selection,row));
  }
  private static boolean file(OpenDataSelection selection,Row row){
    return selection.select(row).part()==OpenDataSelection.Part.FILE;
  }
  private static Row reachable(Row row,Map<UUID,Boolean> published){
    var ends=new HashSet<>(Set.of(new End(LotOverview.START,row.id())));
    var links=new ArrayList<Link>();
    for(var link:row.links())if(ends.contains(link.start()) && (!link.row() || published.get(link.to()))){
      ends.add(link.end());
      links.add(link);
    }
    return new Row(row.id(),row.values(),row.localKeys(),links);
  }

  private List<Row> load(OpenDataSource source,OpenDataSelection selection,List<UUID> ids,ServingAuthorizationContext viewer){
    var db=state.db;
    var h=source.generation().visibleHash();
    var roots=vertices(h,ids);
    var handoffs=roots.values().stream().map(v->str(v.body(),"handoffId")).toArray(String[]::new);
    var originals=new HashMap<String,JsonNode>();
    var records=db.sql("""
        select d.handoff_id,d.raw_id,d.row_ordinal,r.record,r.record_hash
        from ouf_udp.lot_delivery d join ouf_udp.lot_generation g on g.candidate_id=d.candidate_id
        left join ouf_udp.lot_row r on r.candidate_id=d.candidate_id and r.ordinal=d.row_ordinal
        where g.visible_hash=:h and d.handoff_id=any(:ids)
        """).param("h",h).param("ids",handoffs).query().listOfRows();
    for(var r:records){
      var raw=r.get("row_ordinal")==null?intake.lotRaw(catalog.get((UUID)r.get("raw_id"))):
          LotRow.read((String)r.get("record"),(String)r.get("record_hash"));
      originals.put((String)r.get("handoff_id"),raw);
    }
    var selected=selection.chosen;
    var links=new HashMap<UUID,Set<Link>>();
    var groups=linked(source,roots,viewer,selected,links);
    var result=new ArrayList<Row>();
    for(var root:roots.values()){
      if(viewer!=null && !LotServing.anyReadable(root.row(),root.body(),viewer,"urban.object.search"))throw LotServing.invisible();
      var raw=originals.get(str(root.body(),"handoffId"));
      if(raw==null)throw new IllegalStateException("UDP_INCOMPLETE_READ");
      var values=new HashMap<OpenDataRule.Key,List<Cell>>();
      var local=new TreeMap<String,String>();
      for(var leaf:source.data().mapping().path("include")){
        String field=str(leaf,"field"),original=raw.path(field).asText("");
        if(CsvLocalKey.technical(leaf)){local.put(field,original);continue;}
        var key=key(leaf);
        boolean linked=!"record".equals(key.node());
        List<Vertex> objects=linked?groups.getOrDefault(root.id(),Map.of()).getOrDefault(key.node(),List.of()):List.of(root);
        var cells=new ArrayList<Cell>();
        for(var object:objects){
          if(viewer!=null && selected.contains(key) &&
              (!LotServing.property(object.row(),object.body(),viewer,"urban.object.search",key.iri()) ||
               linked && !LotServing.readable(object.row(),object.body(),viewer,"urban.object.read",key.iri())))
            throw LotServing.invisible();
          var value=object.body().path("properties").get(key.iri());
          var owner=linked?object.id():null;
          if(value!=null && value.isArray())for(var item:value)cells.add(new Cell(original,item,owner));
          else cells.add(new Cell(original,value,owner));
        }
        if(cells.isEmpty())cells.add(new Cell(original,null));
        values.put(key,cells);
      }
      result.add(new Row(root.id(),values,local,List.copyOf(links.getOrDefault(root.id(),Set.of()))));
    }
    return result;
  }

  /** Follow the same installed paths as v2, including inverse links. Never substitute a different generation. */
  private Map<UUID,Map<String,List<Vertex>>> linked(OpenDataSource source,Map<UUID,Vertex> roots,
      ServingAuthorizationContext viewer,Set<OpenDataRule.Key> selected,Map<UUID,Set<Link>> links){
    var h=source.generation().visibleHash();
    var mapping=source.data().mapping();
    var plan=CsvLinks.plan(mapping,source.selector());
    var type=str(source.selector(),"canonicalType");
    var result=new HashMap<UUID,Map<String,List<Vertex>>>();
    if(plan.isEmpty())return result;
    var needed=new HashSet<String>();
    var nodes=index(mapping.get("nodes"),"id");
    for(var key:selected)for(String id=key.node();!"record".equals(id) && needed.add(id);id=str(nodes.get(id),"parent")){}
    var objects=new HashMap<>(roots);
    var frontier=new LinkedHashSet<Visit>();
    for(var id:roots.keySet())frontier.add(new Visit(id,LotOverview.START,id));
    while(!frontier.isEmpty()){
      var ids=frontier.stream().map(Visit::object).distinct().toArray(UUID[]::new);
      var edges=state.db.sql("""
          select relationship_id,source_object_id,relation_iri,target_object_id from (
            select relationship_id,source_object_id,relation_iri,target_object_id from ouf_udp.lot_edge where visible_hash=:h
            union all select relationship_id,source_object_id,relation_iri,target_object_id from ouf_udp.codelist_visible_edge where visible_hash=:h
            union all select relationship_id,source_object_id,relation_iri,target_object_id from ouf_udp.lot_link where visible_hash=:h
          ) e where source_object_id=any(:ids) or target_object_id=any(:ids)
          """).param("h",h).param("ids",ids).query().listOfRows();
      var adjacency=new HashMap<UUID,List<Map<String,Object>>>();
      for(var edge:edges)for(String side:List.of("source_object_id","target_object_id"))
        adjacency.computeIfAbsent((UUID)edge.get(side),k->new ArrayList<>()).add(edge);
      var missing=new HashSet<>(adjacency.keySet());
      missing.removeAll(objects.keySet());
      if(!missing.isEmpty())objects.putAll(vertices(h,missing));
      var next=new LinkedHashSet<Visit>();
      for(var visit:frontier)for(var edge:adjacency.getOrDefault(visit.object(),List.of())){
        for(var step:plan.get(visit.position())){
          if(!step.iri().equals(edge.get("relation_iri")) ||
              !visit.object().equals(edge.get(step.inverse()?"target_object_id":"source_object_id")))continue;
          var from=objects.get(visit.object());
          var to=objects.get(edge.get(step.inverse()?"source_object_id":"target_object_id"));
          if(!step.type().equals(to.body().path("typeCode").asText()))continue;
          if(viewer!=null && needed.contains(step.node()) && !state.lots.authorizedStep(
              from.row(),from.body(),to.row(),to.body(),step.inverse(),edge,viewer))throw LotServing.invisible();
          if(needed.contains(step.node()))links.computeIfAbsent(visit.root(),k->new LinkedHashSet<>())
              .add(new Link(visit.position(),from.id(),step,to.id(),(String)to.row().get("canonical_type"),step.type().equals(type)));
          if(!next.add(new Visit(visit.root(),step.end(),to.id())))continue;
          if(step.terminal())result.computeIfAbsent(visit.root(),k->new HashMap<>())
              .computeIfAbsent(step.node(),k->new ArrayList<>()).add(to);
        }
      }
      next.removeIf(v->!plan.containsKey(v.position()));
      frontier=next;
    }
    return result;
  }
}
