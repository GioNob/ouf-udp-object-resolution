package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.OpenDataTable.*;
import it.comune.trieste.ouf.udp.OpenDataAccess.Vertex;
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
    return table(source,null);
  }

  OpenDataTable table(OpenDataSource source,OpenDataRule rule){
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
    return OpenDataTable.from(mapping,source.visibility().open(),vocabularies,rule);
  }

  private record Visit(UUID root,LotOverview.Position position,UUID object){}

  /** All of them. */
  Iterable<Row> rows(OpenDataSource source,OpenDataSelection selection){
    return rows(source,selection,null);
  }
  Iterable<Row> rows(OpenDataSource source,OpenDataSelection selection,OpenDataParts parts){
    return ()->new Iterator<>(){
      UUID after;
      Iterator<Row> current=Collections.emptyIterator();
      boolean end;
      final Map<UUID,Boolean> published=new HashMap<>();
      @Override public boolean hasNext(){
        if(!end && !current.hasNext()){
          var page=page(source,selection,after,parts,published);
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

  // A projection may lose its own authority while the root generation stays
  // current. Compare all used vertices in one fresh read, including tellers.
  void verify(OpenDataSource source,Map<UUID,Vertex> used){
    if(!used.isEmpty() && !vertices(source.generation().visibleHash(),used.keySet()).equals(used))
      throw LotServing.changed();
  }

  private List<Row> page(OpenDataSource source,OpenDataSelection selection,UUID after,OpenDataParts parts,
                         Map<UUID,Boolean> published){
    var h=source.generation().visibleHash();
    var ids=state.db.sql("""
        select urban_object_id from ouf_udp.open_data_root where visible_hash=:h and type_code=:type
        and (cast(:after as uuid) is null or urban_object_id>:after)
        order by urban_object_id limit :limit
        """).param("h",h).param("type",str(source.selector(),"canonicalType")).param("after",after,java.sql.Types.OTHER)
        .param("limit",state.lots.roots).query(UUID.class).list();
    if(ids.isEmpty())return List.of();
    var access=new HashMap<UUID,OpenDataAccess>();
    if(parts!=null)for(var id:ids){
      var choice=selection.rule.rows().get(id);
      if(choice!=null && !choice.publish())access.put(id,null);
    }
    var page=load(source,selection,ids,access);
    published(source,selection,page,published,access);
    access.forEach((id,proof)->parts.remember(id,proof.pins()));
    return page;
  }

  /** Only these rows, which must all be there. */
  List<Row> rows(OpenDataSource source,OpenDataSelection selection,List<UUID> ids,Map<UUID,OpenDataAccess> access){
    if(ids.isEmpty())return List.of();
    ids.forEach(id->access.put(id,null));
    var page=load(source,selection,ids,access);
    var published=new HashMap<UUID,Boolean>();
    published(source,selection,page,published,access);
    return page.stream().map(row->reachable(row,published)).toList();
  }

  private static final int KNOWN=50_000;
  /** A link may lead to another row of the table, or to an object that only another row describes: it leaves
   * only if that row leaves too. The decision on a row looks at all its cells and never at those of others,
   * so one more reading is enough. */
  private void published(OpenDataSource source,OpenDataSelection selection,List<Row> page,Map<UUID,Boolean> known,
                         Map<UUID,OpenDataAccess> access){
    var others=new LinkedHashSet<UUID>();
    var needed=new HashMap<UUID,Set<OpenDataAccess>>();
    for(var row:page)for(var link:row.links())if(link.teller()!=null){
      others.add(link.teller());
      if(access.containsKey(row.id()))needed.computeIfAbsent(link.teller(),k->new HashSet<>()).add(access.get(row.id()));
    }
    if(known.size()>KNOWN)known.clear();
    for(var row:page)if(others.contains(row.id())){
      known.computeIfAbsent(row.id(),id->file(selection,row));
      if(access.containsKey(row.id()) && needed.containsKey(row.id()))
        for(var proof:needed.remove(row.id()))proof.dependsOn(access.get(row.id()),inputs(selection,row,known));
    }
    others.removeAll(known.keySet());
    // A cached yes/no cannot authorize a preview or a future historical read.
    others.addAll(needed.keySet());
    var ids=List.copyOf(others);
    for(int i=0;i<ids.size();i+=state.lots.roots){
      var batch=ids.subList(i,Math.min(i+state.lots.roots,ids.size()));
      var evidence=new HashMap<UUID,OpenDataAccess>();
      for(var id:batch)if(needed.containsKey(id))evidence.put(id,null);
      for(var row:load(source,selection,batch,evidence)){
        known.put(row.id(),file(selection,row));
        for(var proof:needed.getOrDefault(row.id(),Set.of()))proof.dependsOn(evidence.get(row.id()),inputs(selection,row,known));
      }
    }
  }
  // A teller that leaves shows its name anyway. One that stays must not say why.
  private static Set<OpenDataRule.Key> inputs(OpenDataSelection selection,Row row,Map<UUID,Boolean> known){
    return selection.inputs(row,known.get(row.id())?OpenDataSelection.Part.FILE:OpenDataSelection.Part.HELD);
  }
  private static boolean file(OpenDataSelection selection,Row row){
    return selection.select(row).part()==OpenDataSelection.Part.FILE;
  }
  private static Row reachable(Row row,Map<UUID,Boolean> published){
    var ends=new HashSet<>(Set.of(new End(LotOverview.START,row.id())));
    var links=new ArrayList<Link>();
    for(var link:row.links())if(ends.contains(link.start()) && (link.teller()==null || published.get(link.teller()))){
      ends.add(link.end());
      links.add(link);
    }
    return new Row(row.id(),row.values(),row.localKeys(),links);
  }

  private List<Row> load(OpenDataSource source,OpenDataSelection selection,List<UUID> ids,Map<UUID,OpenDataAccess> access){
    var h=source.generation().visibleHash();
    var roots=vertices(h,ids);
    var origins=origins(source,roots.values());
    if(origins.size()!=roots.size())throw new IllegalStateException("UDP_INCOMPLETE_READ");
    var selected=selection.chosen;
    var links=new HashMap<UUID,List<Link>>();
    if(access!=null)access.replaceAll((id,unused)->new OpenDataAccess(roots.get(id),false));
    var groups=linked(source,roots,origins,access,selected,links);
    var result=new ArrayList<Row>();
    for(var root:roots.values()){
      var raw=origins.get(str(root.body(),"handoffId")).record();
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
          var value=object.body().path("properties").get(key.iri());
          var owner=linked?object.id():null;
          if(value!=null && value.isArray())for(var item:value)cells.add(new Cell(original,item,owner));
          else cells.add(new Cell(original,value,owner));
        }
        if(cells.isEmpty())cells.add(new Cell(original,null));
        values.put(key,cells);
      }
      result.add(new Row(root.id(),values,local,links.getOrDefault(root.id(),List.of())));
    }
    return result;
  }

  /** The row that an element comes from. */
  private record Origin(String row,JsonNode record,UUID root){@Override public String toString(){return "Origin";}}
  private Map<String,Origin> origins(OpenDataSource source,Collection<Vertex> objects){
    var result=new HashMap<String,Origin>();
    if(objects.isEmpty())return result;
    var pin=source.generation();
    var handoffs=objects.stream().map(v->str(v.body(),"handoffId")).toArray(String[]::new);
    // Membership pins the original even after several generations with no delivery for this object.
    var records=pin.comparison()==null?state.db.sql("""
        select d.handoff_id,d.raw_id,d.row_ref,d.row_ordinal,r.record,r.record_hash
        from ouf_udp.lot_delivery d join ouf_udp.lot_generation g on g.candidate_id=d.candidate_id
        left join ouf_udp.lot_row r on r.candidate_id=d.candidate_id and r.ordinal=d.row_ordinal
        where g.visible_hash=:h and d.handoff_id=any(:ids)
        """).param("h",pin.visibleHash()).param("ids",handoffs).query().listOfRows():state.db.sql("""
        select d.handoff_id,d.raw_id,d.row_ref,d.row_ordinal,r.record,r.record_hash,s.object_id as root
        from unnest(cast(:ids as uuid[]),cast(:handoffs as text[])) x(id,handoff)
        join ouf_udp.csv_comparison j on j.ref=:ref and j.state='APPLIED'
        join ouf_udp.csv_member m on m.generation=j.generation and m.object_id=x.id
        join ouf_udp.csv_comparison o on o.source=m.source and o.lot=m.origin_lot and o.seq=m.origin_seq
        join ouf_udp.lot_generation g on g.partition_id=:p and g.seq=m.origin_seq
        join ouf_udp.lot_candidate c on c.id=g.candidate_id and c.state='PROMOTED' and c.bundle_ref=o.publication
        join ouf_udp.lot_delivery d on d.candidate_id=c.id and d.handoff_id=x.handoff
        join ouf_udp.csv_slot s on s.ref=o.ref and s.pos=(d.payload#>>'{lotOccurrence,ordinal}')::int and s.depth=0
        left join ouf_udp.lot_row r on r.candidate_id=d.candidate_id and r.ordinal=d.row_ordinal
        """).param("ref",pin.comparison()).param("p",source.data().partition()).param("handoffs",handoffs)
        .param("ids",objects.stream().map(Vertex::id).toArray(UUID[]::new)).query().listOfRows();
    var segments=new HashMap<UUID,LakeCatalogRepository.Segment>();
    var ids=records.stream().filter(r->r.get("row_ordinal")==null).map(r->(UUID)r.get("raw_id")).distinct().toArray(UUID[]::new);
    var originals=pin.comparison()!=null && ids.length>0?catalog.originals(ids,segments):null;
    for(var r:records){
      var id=(UUID)r.get("raw_id");
      var raw=r.get("row_ordinal")!=null?LotRow.read((String)r.get("record"),(String)r.get("record_hash")):
          originals==null?intake.lotRaw(catalog.get(id)):intake.lotRaw(originals.get(id),segments.get(id));
      result.put((String)r.get("handoff_id"),new Origin((String)r.get("row_ref"),raw,(UUID)r.get("root")));
    }
    return result;
  }

  private Map<String,UUID> members(LotServing.Generation pin,Set<UUID> roots){
    var result=new HashMap<String,UUID>();
    state.db.sql("""
        select o.body->>'handoffId',o.urban_object_id from ouf_udp.csv_comparison j
        join ouf_udp.csv_support s on s.generation=j.generation
        join ouf_udp.lot_object o on o.visible_hash=:h and o.urban_object_id=s.object_id
        where j.ref=:ref and s.root_id=any(:roots)
        """).param("h",pin.visibleHash()).param("ref",pin.comparison()).param("roots",roots.toArray(UUID[]::new))
        .query(r->{result.put(r.getString(1),r.getObject(2,UUID.class));});
    return result;
  }

  /** The object that each of these elements was given on arrival. That of a row never changes. */
  private Map<String,UUID> delivered(String h,Collection<String> handoffs){
    var result=new HashMap<String,UUID>();
    if(!handoffs.isEmpty())state.db.sql("""
        select d.handoff_id,d.urban_id from ouf_udp.lot_delivery d join ouf_udp.lot_generation g on g.candidate_id=d.candidate_id
        where g.visible_hash=:h and d.handoff_id=any(:ids)
        """).param("h",h).param("ids",handoffs.toArray(String[]::new)).query(r->{result.put(r.getString(1),r.getObject(2,UUID.class));});
    return result;
  }

  /** One place to look at from an object already reached. @param sent the element that the row sends for this
   * place, if it sends one */
  private record Place(Visit visit,LotOverview.Step step,JsonNode hop,String sent){boolean keyed(){return !hop.get("key").isEmpty();}}
  private record Met(Place place,Vertex to,Map<String,Object> edge){
    String teller(){return str(to.body(),"handoffId");}
    boolean own(){return place.sent().equals(teller());}
  }

  /** Follow the installed paths of v2, including inverse links, but only the steps that the row itself says: several
   * rows can attach objects to the same one, and what another row says leaves with that row. Nothing is lost, because
   * each row that leaves brings its own. Never substitute a different generation. */
  private Map<UUID,Map<String,List<Vertex>>> linked(OpenDataSource source,Map<UUID,Vertex> roots,Map<String,Origin> origins,
      Map<UUID,OpenDataAccess> access,Set<OpenDataRule.Key> selected,Map<UUID,List<Link>> links){
    var h=source.generation().visibleHash();
    var mapping=source.data().mapping();
    var plan=CsvLinks.plan(mapping,source.selector());
    var type=str(source.selector(),"canonicalType");
    var result=new HashMap<UUID,Map<String,List<Vertex>>>();
    if(plan.isEmpty())return result;
    var needed=new HashSet<String>();
    var nodes=index(mapping.get("nodes"),"id");
    var groups=index(mapping.get("groups"),"id");
    var graph=new LotGraph(mapping,JSON.createObjectNode());
    graph.versioned=source.generation().comparison()!=null;
    var members=graph.versioned?members(source.generation(),roots.keySet()):null;
    for(var key:selected)for(String id=key.node();!"record".equals(id) && needed.add(id);id=str(nodes.get(id),"parent")){}
    var objects=new HashMap<>(roots);
    var known=new HashMap<>(origins);
    var frontier=new LinkedHashSet<Visit>();
    for(var id:roots.keySet())frontier.add(new Visit(id,LotOverview.START,id));
    while(!frontier.isEmpty()){
      var places=new ArrayList<Place>();
      for(var visit:frontier){
        String row=origins.get(str(roots.get(visit.root()).body(),"handoffId")).row();
        for(var step:plan.get(visit.position()))places.add(new Place(visit,step,nodes.get(step.node()).get("path").get(step.step()-1),
            LotOccurrence.handoff(row,step.node(),step.step())));
      }
      var delivered=members!=null?members:delivered(h,places.stream().map(Place::sent).toList());
      // Very many rows can meet at one object. What has no key is looked for from its own side, where it is alone.
      var out=new HashSet<UUID>();
      var in=new HashSet<UUID>();
      for(var place:places){
        var from=place.keyed()?place.visit().object():delivered.get(place.sent());
        if(from!=null)(place.keyed()==place.step().inverse()?in:out).add(from);
      }
      var edges=state.db.sql("""
          select relationship_id,source_object_id,relation_iri,target_object_id from (
            select relationship_id,source_object_id,relation_iri,target_object_id from ouf_udp.lot_edge where visible_hash=:h
            union all select relationship_id,source_object_id,relation_iri,target_object_id from ouf_udp.codelist_visible_edge where visible_hash=:h
            union all select relationship_id,source_object_id,relation_iri,target_object_id from ouf_udp.lot_link
              where visible_hash=:h and not :separateTargets
          ) e where source_object_id=any(:out) or target_object_id=any(:in)
          """).param("h",h).param("separateTargets",state.config.objectUrlEnabled())
          .param("out",out.toArray(UUID[]::new)).param("in",in.toArray(UUID[]::new)).query().listOfRows();
      var adjacency=new HashMap<UUID,List<Map<String,Object>>>();
      for(var edge:edges)for(String side:List.of("source_object_id","target_object_id"))
        adjacency.computeIfAbsent((UUID)edge.get(side),k->new ArrayList<>()).add(edge);
      record Way(Place place,UUID to,Map<String,Object> edge){}
      var ways=new ArrayList<Way>();
      for(var place:places)for(var edge:adjacency.getOrDefault(
          place.keyed()?place.visit().object():delivered.get(place.sent()),List.of())){
        var step=place.step();
        var to=(UUID)edge.get(step.inverse()?"source_object_id":"target_object_id");
        if(step.iri().equals(edge.get("relation_iri")) && place.visit().object().equals(edge.get(step.inverse()?"target_object_id":"source_object_id"))
            && (place.keyed() || to.equals(delivered.get(place.sent()))))ways.add(new Way(place,to,edge));
      }
      var missing=new HashSet<UUID>();
      for(var way:ways)if(!objects.containsKey(way.to()))missing.add(way.to());
      if(!missing.isEmpty())objects.putAll(vertices(h,missing));
      var met=ways.stream().map(w->new Met(w.place(),objects.get(w.to()),w.edge()))
          .filter(m->m.place().step().type().equals(m.to().body().path("typeCode").asText())).toList();
      // An object with a key is written once for all the rows that name it: compare what they call it.
      var others=met.stream().filter(m->!m.own()).toList();
      known.putAll(origins(source,others.stream().map(Met::to).filter(v->!known.containsKey(str(v.body(),"handoffId"))).distinct().toList()));
      var said=Collections.<Met>newSetFromMap(new IdentityHashMap<>());
      var tellers=new HashSet<String>();
      for(var m:others){
        var hop=m.place().hop();
        var teller=known.get(m.teller());
        var group=hop.has("recordGroup")?groups.get(str(hop,"recordGroup")):null;
        if(group!=null && !group.get("id").equals(LotGraph.group(mapping,teller.record()).get("id")))continue;
        var called=graph.names(hop.get("key"),origins.get(str(roots.get(m.place().visit().root()).body(),"handoffId")).record());
        if(called.isEmpty() || !called.equals(graph.names((group==null?hop:group).get("key"),teller.record())))continue;
        said.add(m);
        if(group==null && !delivered.containsKey(m.place().sent()))tellers.add(LotOccurrence.handoff(teller.row(),"record",0));
      }
      if(members==null)delivered.putAll(delivered(h,tellers));
      var next=new LinkedHashSet<Visit>();
      for(var m:met){
        if(!m.own() && !said.contains(m))continue;
        var visit=m.place().visit();
        var step=m.place().step();
        var from=objects.get(visit.object());
        var to=m.to();
        boolean row=step.type().equals(type);
        if(access!=null && access.containsKey(visit.root()))
          access.get(visit.root()).step(from,to,visit.position(),step,m.edge());
        if(!next.add(new Visit(visit.root(),step.end(),to.id())))continue;
        UUID teller=row?to.id():null;
        if(!row && !m.own() && !delivered.containsKey(m.place().sent())){
          // This row names the object and says nothing about it: what is known of it comes from another one.
          var origin=known.get(m.teller());
          teller=members!=null?origin.root():delivered.get(LotOccurrence.handoff(origin.row(),"record",0));
          if(teller==null)throw new IllegalStateException("UDP_INCOMPLETE_READ");
        }
        if(needed.contains(step.node()))links.computeIfAbsent(visit.root(),k->new ArrayList<>())
            .add(new Link(visit.position(),from.id(),step,to.id(),(String)to.row().get("canonical_type"),row,teller));
        if(step.terminal())result.computeIfAbsent(visit.root(),k->new HashMap<>())
            .computeIfAbsent(step.node(),k->new ArrayList<>()).add(to);
      }
      next.removeIf(v->!plan.containsKey(v.position()));
      frontier=next;
    }
    return result;
  }
}
