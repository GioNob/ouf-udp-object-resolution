package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotReferences.*;
import static it.comune.trieste.ouf.udp.LotServing.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.sql.Types;
import java.util.*;
import java.util.function.Consumer;

/** Request-local, inside a repeatable-read transaction. Index membership is
 * never an authorization, a proof of uniqueness or a degree. */
final class LotReferenceReader implements Lookup {
  private final LotServing lots;
  private final ServingAuthorizationContext auth;
  private final String capability;
  private final Map<Plan,String> indexes=new LinkedHashMap<>();
  private final Map<Obj,Map<String,Object>> rows=new HashMap<>();
  private final Map<String,String> versions=new HashMap<>();
  private final Map<String,String> inverses=new HashMap<>();
  private final Map<String,Boolean> allowedModels=new HashMap<>();
  private final Map<Edge,UUID> storedIds=new HashMap<>();
  private final Set<String> live=new HashSet<>();
  private static final String READ="urban.object.read";
  private static final int BLOCK=256;
  private Obj anchor;
  private Graph degrees;
  private boolean diagnostic;
  private boolean reviewing;
  private final Set<String> incomplete=new HashSet<>();
  private final Map<String,String> compatibility=new HashMap<>();
  private final Set<Proof> malformed=new HashSet<>();
  private final Map<String,Publication> publications=new HashMap<>();
  private final Map<String,String> sourceTypes=new HashMap<>();
  private final Map<String,JsonNode> specs=new HashMap<>();
  private final Map<Proof,Long> revisions=new HashMap<>();

  record Doubt(JsonNode spec,Proof proof,String reason,List<Obj> candidates,boolean complete,
               long revision,String sourceGeneration,String targetGeneration){}

  private UUID beforeList;
  List<Doubt> doubts(Map<String,Object> row,UUID beforeList){
    this.beforeList=beforeList;
    reviewing=true;
    var result=new ArrayList<Doubt>();
    for(var f:inspect(row)){
      if(Set.of("MATCH","WITHDRAWN").contains(f.state()))continue;
      for(var proof:f.proofs()){
        var spec=specs.get(proof.rule());
        if(spec==null || !anchor.equals(proof.origin()))continue;
        if("OPEN".equals(f.state()) && !malformed.contains(proof))continue;
        String reason=malformed.contains(proof) || "INCONSISTENT".equals(f.state())?"CONTRADICTED":f.state();
        var candidates=f.edge()==null?f.candidates():List.of(f.edge().opposite(anchor));
        boolean complete=!malformed.contains(proof) && !incomplete.contains(proof.rule()) && candidates.size()<=25;
        result.add(new Doubt(spec,proof,reason,candidates,complete,revisions.getOrDefault(proof,0L),
            versions.get(anchor.list()),versions.get(spec.at("/rule/a/elenco").asText())));
      }
    }
    return result;
  }
  private boolean usedOwner;

  LotReferenceReader(LotServing lots,ServingAuthorizationContext auth,String capability){
    this.lots=lots;
    this.auth=auth;
    this.capability=capability;
  }

  record Match(UUID id,UUID source,String relation,String inverse,UUID target,String type){
    Map<String,Object> view(boolean inbound){
      return Map.of("relationship_id",id,"source_object_id",source,"relation_iri",inbound?inverse:relation,"target_object_id",target);
    }
    UUID other(boolean inbound){return inbound?source:target;}
  }

  // A stored edge managed by the graph can lead to a third partition with the same IRI.
  private final Map<String,SortedMap<String,String>> endpoints=new TreeMap<>();

  // Index identifiers are hashes of the complete active documents (including
  // rule and definition versions). Both partitions can affect cardinality.
  List<List<String>> dependencies(String iri,boolean inbound){
    var result=new ArrayList<List<String>>();
    indexes.forEach((plan,id)->{
      var rule=plan.rule();
      if(iri.equals(rule.relation()) || inbound && iri.equals(inverses.get(rule.relation())))
        result.add(Arrays.asList(id,versions.get(rule.from()),versions.get(rule.to())));
    });
    endpoints.forEach((relation,seen)->{
      if(iri.equals(relation) || inbound && iri.equals(inverses.get(relation)))
        seen.forEach((generation,visibility)->result.add(Arrays.asList(relation,generation,visibility)));
    });
    return result;
  }

  boolean manages(String iri){return inverses.containsKey(iri);}

  // A generation has a primary key on visible_hash. Resolve it once per list
  // only when evaluating links, never once per row of an ordinary object page.
  private final Map<String,String> partitionsByHash=new HashMap<>();
  private String partition(Map<String,Object> row){
    return partitionsByHash.computeIfAbsent((String)row.get("visible_hash"),hash->
        lots.db.sql("select partition_id from ouf_udp.lot_generation where visible_hash=:h")
            .param("h",hash).query(String.class).single());
  }

  private void prepare(Map<String,Object> origin){
    String list=partition(origin);
    anchor=new Obj(list,(UUID)origin.get("urban_object_id"));
    rows.put(anchor,origin);
    var active=lots.db.sql("""
        with rules as (
          select active,rule_id,active#>>'{rule,relazione}' iri from ouf_udp.lot_reference_install
          where tenant_id=:tenant and active#>>'{rule,attiva}'='true')
        select active::text from rules where iri in (
          select iri from rules where :list in (active#>>'{rule,da}',active#>>'{rule,a,elenco}')
          union all select relation_iri from ouf_udp.lot_edge where visible_hash=:h and source_object_id=:id
          union all select relation_iri from ouf_udp.lot_edge where visible_hash=:h and target_object_id=:id
          union all select relation_iri from ouf_udp.codelist_visible_edge where visible_hash=:h
            and (source_object_id=:id or target_object_id=:id)
          union all select relation_iri from ouf_udp.lot_link where (visible_hash=:h or dependency_hash=:h)
            and (source_object_id=:id or target_object_id=:id))
        order by rule_id
        """).param("tenant",auth.tenantId()).param("list",list,Types.VARCHAR)
        .param("id",anchor.id()).param("h",origin.get("visible_hash")).query(String.class).list();
    if(active.isEmpty())return;
    var partitions=new HashSet<String>();
    for(String spec:active){
      var document=LotContract.read(spec);
      var index=LotReferenceIndex.parse(document);
      if(document.has("binding")){
        if(!ReferenceRules.current(lots.db,document))continue;
        compatibility.put(index.id(),ReferenceRules.decisionCompatibility(document));
        publications.put(index.id(),Publication.governed(document.at("/binding/spec/visibility").textValue()));
        sourceTypes.put(index.id(),LotContract.str(document,"sourceType"));
        if(reviewing)specs.put(LotContract.str(document,"id"),document);
      }else publications.put(index.id(),Publication.LEGACY);
      indexes.put(index.plan(),index.id());
      var r=index.plan().rule();
      partitions.add(r.from());
      partitions.add(r.to());
      inverses.merge(r.relation(),r.inverse(),(x,y)->Mode.compare(x,y)<0?x:y);
    }
    lots.db.sql("""
        select partition_id,visible_hash from ouf_udp.lot_current
        where tenant_id=:tenant and partition_id=any(:parts)
        """).param("tenant",auth.tenantId()).param("parts",partitions.toArray(String[]::new))
        .query(rs->{versions.put(rs.getString(1),rs.getString(2));});
  }

  private boolean requestedInbound;
  private Consumer<Match> deniedStored;

  void matches(Map<String,Object> origin,boolean inbound,Consumer<Match> take,Consumer<Match> denied){
    requestedInbound=inbound;
    deniedStored=denied;
    prepare(origin);
    if(indexes.isEmpty())return;
    Consumer<Edge> emit=e->{
      if(!anchor.equals(inbound?e.target():e.source()))return;
      var end=e.opposite(anchor);
      var other=required(end);
      if("urban.object.related_search".equals(capability))
        endpoints.computeIfAbsent(e.relation(),ignored->new TreeMap<>())
            .put((String)other.get("visible_hash"),(String)other.get("_visibility"));
      take.accept(new Match(storedIds.getOrDefault(e,e.id()),e.source().id(),e.relation(),inverses.get(e.relation()),e.target().id(),
          (String)other.get("canonical_type")));
    };
    degrees=new Graph(emit).direction(inbound);
    around(anchor,List.copyOf(indexes.keySet()),this,degrees);
    // Proofs outlive a row block. Reload only surviving endpoints, in batches.
    var certain=degrees.certain();
    for(int i=0;i<certain.size();i+=BLOCK){
      var batch=certain.subList(i,Math.min(i+BLOCK,certain.size()));
      var ids=new HashMap<String,List<UUID>>();
      for(var edge:batch)if(anchor.equals(inbound?edge.target():edge.source())){
        var end=edge.opposite(anchor);
        ids.computeIfAbsent(end.list(),k->new ArrayList<>()).add(end.id());
      }
      ids.forEach(this::load);
      batch.forEach(emit);
      rows.keySet().removeIf(o->!o.equals(anchor));
    }
    if(usedOwner)lots.requireReader(auth.tenantId());
  }

  // The graph already used this endpoint as evidence. Losing it on reload
  // invalidates the entire proof, including any earlier matches on the page.
  private Map<String,Object> required(Obj endpoint){
    var row=rows.get(endpoint);
    if(row==null)throw invisible();
    return row;
  }

  record Finding(String state,Edge edge,Set<Proof> proofs,List<Obj> candidates,
      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
      String group,
      @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
      Set<Proof> corrected){}
  List<Finding> inspect(Map<String,Object> origin){
    diagnostic=true;
    prepare(origin);
    var graph=around(anchor,List.copyOf(indexes.keySet()),this);
    if(usedOwner)lots.requireReader(auth.tenantId());
    return findings(graph,anchor);
  }

  static List<Finding> findings(Graph graph,Obj anchor){
    var result=new ArrayList<Finding>();
    var conflicts=new LinkedHashSet<>(graph.contradicted());
    for(var edges:List.of(graph.certain(),conflicts))for(var edge:edges){
      if(!edge.source().equals(anchor) && !edge.target().equals(anchor))continue;
      var proofs=graph.proofs(edge);
      var corrected=proofs.stream().filter(graph::corrected).collect(java.util.stream.Collectors.toUnmodifiableSet());
      result.add(new Finding(conflicts.contains(edge)?"CONTRADICTED":"MATCH",edge,proofs,List.of(),null,corrected));
    }
    graph.unresolved().forEach((proof,resolution)->{
      if(anchor.equals(proof.origin()))result.add(new Finding(resolution.state().name(),null,Set.of(proof),
          resolution.candidates(),graph.group(proof),Set.of()));
    });
    return List.copyOf(result);
  }

  public void materialized(Graph graph,Obj near){
    if(indexes.isEmpty())return;
    if(!diagnostic)rows.keySet().removeIf(o->!o.equals(anchor) && !o.equals(near));
    if(!rows.containsKey(near))load(near.list(),List.of(near.id()));
    for(boolean inbound:List.of(false,true)){
      lots.storedMatches(required(near),inbound,null,BLOCK,auth,capability,this::manages,(m,row)->{
        usedOwner|=ownerRow(row);
        var other=new Obj(partition(row),m.other(inbound));
        versions.putIfAbsent(other.list(),(String)row.get("visible_hash"));
        rows.put(other,row);
        var edge=inbound?new Edge(other,m.relation(),near):new Edge(near,m.relation(),other);
        storedIds.putIfAbsent(edge,m.id());
        graph.add(edge,new Proof("stored:"+m.id(),edge.source(),List.of()));
        if(!diagnostic){
          if(graph.constrained(edge.relation()) && !graph.retained(edge))storedIds.remove(edge);
          if(!other.equals(anchor) && !other.equals(near))rows.remove(other);
        }
      },m->{
        if(near.equals(anchor) && inbound==requestedInbound && deniedStored!=null)
          deniedStored.accept(new Match(m.id(),m.source(),m.relation(),inverses.get(m.relation()),m.target(),m.type()));
      },ignored->false);
    }
  }

  private static final String CITATIONS="""
      select l.origin,l.original::text,l.canonical::text,d.version,d.target_list,d.target,l.link_hash,d.compatibility_hash
      from ouf_udp.lot_reference_posting l
      left join lateral (
        select version,target_list,target,compatibility_hash from ouf_udp.lot_reference_decision d
        where d.tenant_id=:tenant and d.rule_id=:rule and d.origin_list=:src and d.origin=l.origin
          and d.fingerprint=md5(l.original::text) and d.original=l.original %s order by version desc limit 1
      ) d on true
      where l.visible_hash=:h and l.plan=:plan and not l.offered
        and not ouf_udp.hidden(l.visible_hash,l.origin)
        and (cast(:last as uuid) is null or (l.origin,l.link_hash)>(:last,:hash)) and
      """;

  // Validation only. Reconstruct the frozen doubts under today's permissions,
  // excluding exactly the audit rows committed by this list, never later corrections.
  private static final String BEFORE_LIST="""
      and not exists (
        select from ouf_udp.reference_evidence e join ouf_udp.reference_command c using(decision_ref)
        where e.audit_id::text=d.decision_ref and c.tenant_id=d.tenant_id and c.rule_id=d.rule_id
          and c.actor=:actor and c.command->>'listId'=:listId and c.receipt->>'state'='DECIDED')
      """;

  public void each(Plan p,Obj near,Consumer<Citation> accept){
    var r=p.rule();
    if(!versions.containsKey(r.from()))return;
    if(near.list().equals(r.from()))read(p,near,"l.origin=:id",accept);
    if(near.list().equals(r.to()) && versions.containsKey(r.to())){
      read(p,near,"""
          (l.key_hash,l.canonical) in (select key_hash,canonical from ouf_udp.lot_reference_posting
            where visible_hash=:other and plan=:plan and offered and origin=:id)
          """,accept);
      read(p,near,"""
          l.origin in (select origin from ouf_udp.lot_reference_decision
            where tenant_id=:tenant and rule_id=:rule and origin_list=:src and target_list=:dest and target=:id)
          and d.target_list=:dest and d.target=:id
          """,accept);
    }
  }

  private record Entry(Citation citation,byte[] hash){}
  private void read(Plan p,Obj near,String predicate,Consumer<Citation> accept){
    var r=p.rule();
    Entry after=null;
    do{
      if(degrees!=null && degrees.saturated(r))return;
      var query=lots.db.sql(CITATIONS.formatted(beforeList==null?"":BEFORE_LIST)+predicate+" order by l.origin,l.link_hash limit :block")
          .param("tenant",auth.tenantId()).param("rule",r.id()).param("src",r.from())
          .param("h",versions.get(r.from())).param("plan",indexes.get(p)).param("id",near.id())
          .param("last",after==null?null:after.citation.origin().id(),Types.OTHER)
          .param("hash",after==null?new byte[0]:after.hash).param("block",BLOCK);
      if(beforeList!=null)query.param("actor",auth.subject()).param("listId",beforeList.toString());
      if(predicate.contains(":other"))query.param("other",versions.get(r.to()));
      if(predicate.contains(":dest"))query.param("dest",r.to());
      var entries=query.query((rs,n)->{
        var origin=new Obj(r.from(),rs.getObject(1,UUID.class));
        var text=new ArrayList<JsonNode>();
        stored(rs.getString(2)).forEach(text::add);
        var key=new ArrayList<String>();
        if(rs.getString(3)!=null)stored(rs.getString(3)).forEach(x->key.add(x.asText()));
        var choice=rs.getObject(4)==null?null:new Choice(rs.getString(5)==null?null:new Obj(rs.getString(5),rs.getObject(6,UUID.class)));
        if(reviewing){
          var proof=new Proof(r.id(),origin,text);
          revisions.put(proof,rs.getLong(4));
          if(key.isEmpty() && r.separator()!=null && text.size()==1 && text.getFirst().isTextual()
              && text.getFirst().asText().split(java.util.regex.Pattern.quote(r.separator()),1025).length>1024)
            malformed.add(proof);
        }
        if(!Objects.equals(rs.getString(8),compatibility.get(indexes.get(p))))choice=null;
        return new Entry(new Citation(origin,new Token(text,key.isEmpty()?null:key),choice),rs.getBytes(7));
      }).list();
      load(r.from(),entries.stream().map(e->e.citation.origin().id()).toList());
      load(r.to(),entries.stream().map(e->e.citation.choice()).filter(Objects::nonNull).map(Choice::selected)
          .filter(o->o!=null && r.to().equals(o.list())).map(Obj::id).toList());
      for(var entry:entries)accept.accept(entry.citation);
      if(!diagnostic)rows.keySet().removeIf(o->!o.equals(anchor) && !o.equals(near));
      if(entries.size()<BLOCK)return;
      after=entries.getLast();
    }while(true);
  }

  private void load(String list,Collection<UUID> requested){
    if(!versions.containsKey(list))return;
    UUID[] ids=requested.stream().distinct().filter(id->!rows.containsKey(new Obj(list,id))).toArray(UUID[]::new);
    if(ids.length==0)return;
    for(var row:lots.linkRows(" and visible_hash=:h and urban_object_id=any(:ids)",auth,
        q->q.param("h",versions.get(list)).param("ids",ids))){
      usedOwner|=ownerRow(row);
      rows.put(new Obj(list,(UUID)row.get("urban_object_id")),row);
    }
  }

  private record Wanted(Plan plan,List<String> key){}
  private record Offer(Obj obj,List<JsonNode> evidence){}
  private final Map<Wanted,List<Offer>> offers=new HashMap<>();
  public void permittedCandidates(Plan p,Obj origin,Token token,Selection selection){
    String list=p.rule().to();
    if(!versions.containsKey(list))return;
    var key=new Wanted(p,token.key());
    var cached=offers.get(key);
    if(cached!=null){
      load(list,cached.stream().map(o->o.obj.id()).toList());
      for(var offer:cached){
        required(offer.obj);
        if(permitted(p,origin,offer.obj))selection.accept(offer.obj,offer.evidence);
        else if(compatibility.containsKey(indexes.get(p))){
          selection.incomplete();
          if(reviewing)incomplete.add(p.rule().id());
        }
      }
      return;
    }
    UUID after=null;
    while(true){
      var page=lots.db.sql("""
          select origin,original::text from ouf_udp.lot_reference_posting l
          where visible_hash=:h and plan=:plan and offered
            and key_hash='sha256:'||encode(sha256(convert_to(cast(:key as jsonb)::text,'UTF8')),'hex')
            and canonical=cast(:key as jsonb) and (cast(:after as uuid) is null or origin>:after)
            and not ouf_udp.hidden(l.visible_hash,l.origin)
          order by origin limit :block
          """).param("h",versions.get(list)).param("plan",indexes.get(p))
          .param("key",LotContract.JSON.valueToTree(token.key()).toString()).param("after",after,Types.OTHER)
          .param("block",BLOCK).query((rs,n)->{
            var obj=new Obj(list,rs.getObject(1,UUID.class));
            if(p.profile()==null || rs.getString(2)==null)return new Offer(obj,null);
            var evidence=new ArrayList<JsonNode>();
            stored(rs.getString(2)).forEach(evidence::add);
            return new Offer(obj,evidence);
          }).list();
      var ids=page.stream().map(o->o.obj.id()).toList();
      var fresh=new HashSet<Obj>();
      for(var id:ids){
        var obj=new Obj(list,id);
        if(!rows.containsKey(obj))fresh.add(obj);
      }
      load(list,ids);
      if(after==null && ids.size()<BLOCK && (!compatibility.containsKey(indexes.get(p)) || page.stream().allMatch(o->rows.containsKey(o.obj)))){
        if(offers.size()>=BLOCK)offers.clear();
        offers.put(key,page.stream().filter(o->rows.containsKey(o.obj)).toList());
      }
      for(var offer:page){
        if(permitted(p,origin,offer.obj)){
          selection.accept(offer.obj,offer.evidence);
          if(!diagnostic && selection.settled())break;
        }else if(compatibility.containsKey(indexes.get(p))){
          selection.incomplete();
          if(reviewing)incomplete.add(p.rule().id());
        }
      }
      if(!diagnostic){
        fresh.remove(selection.retained());
        fresh.forEach(rows::remove);
        if(selection.settled())break;
      }
      if(ids.size()<BLOCK)break;
      after=ids.getLast();
    }
  }

  public boolean readable(Plan p,Obj who){
    var row=rows.get(who);
    var sourceType=sourceTypes.get(indexes.get(p));
    if(row==null || publications.get(indexes.get(p))==Publication.DENIED || sourceType!=null && !sourceType.equals(row.get("canonical_type"))
        || !inputs(row,p.rule().columns(),p.rule().relation()))return false;
    return !diagnostic || reviewing || auth.permits("lineage.raw.read","object",who.id(),"RESTRICTED",
        Map.of("revisionRef",row.get("current_revision_id").toString(),"sourceRef",row.get("_policy_source").toString(),
            "jobRef",row.get("_policy_job").toString()));
  }

  public boolean permitted(Plan p,Obj who,Obj target){
    var r=p.rule();
    var cited=rows.get(target);
    var citing=rows.get(who);
    if(cited==null || citing==null || p.key()==null || !p.key().type().equals(cited.get("canonical_type")))return false;
    var edge=r.edge(who,target);
    var view=new Match(edge.id(),edge.source().id(),edge.relation(),r.inverse(),edge.target().id(),"").view(false);
    var publication=publications.getOrDefault(indexes.get(p),Publication.DENIED);
    if(publication==Publication.DENIED)return false;
    return inputs(citing,r.columns(),r.relation()) && inputs(cited,p.key().fields(),r.relation())
        && end(citing,view,r.reversed(),publication) && end(cited,view,!r.reversed(),publication);
  }

  private boolean inputs(Map<String,Object> row,List<String> fields,String iri){
    var body=stored((String)row.get("lot_body"));
    String h=(String)row.get("visible_hash");
    for(String field:fields){
      if(!readableInput(row,body,auth,field))return false;
    }
    if(!live.contains(h)){
      if(!lots.live(row,auth))return false;
      live.add(h);
    }
    if(row.get("_model")!=null && !allowedModels.computeIfAbsent(h+"\n"+iri,
        ignored->modelAllows(lots.db,h,iri)))return false;
    return !fields.isEmpty() || lots.readableAnchor(row,auth);
  }

  static boolean readableInput(Map<String,Object> row,JsonNode body,ServingAuthorizationContext viewer,String field){
    return body.path("properties").hasNonNull(field) && property(row,body,viewer,READ,field)
        && (row.get("_inputs")==null || inputsAllowed(row,body.path("labels"),viewer,READ,
            row.get("urban_object_id"),Map.of("propertyIri",field)));
  }

  static boolean modelAllows(org.springframework.jdbc.core.simple.JdbcClient db,String h,String iri){
    return db.sql("""
        select exists(select from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
          left join ouf_udp.lot_model m on m.bundle_ref=c.bundle_ref
          left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
          where g.visible_hash=:h and (m.bundle_ref is null or
              coalesce(jsonb_exists(ouf_udp.model_allowed(m.links,v.links),:iri),true)))
        """).param("h",h).param("iri",iri).query(Boolean.class).single();
  }

  private boolean end(Map<String,Object> row,Map<String,Object> view,boolean inbound,Publication publication){
    var body=stored((String)row.get("lot_body"));
    // The generation and at least one visible input have just been proved above.
    return lots.authorizeEnd(row,body,inbound,view,auth,capability,publication);
  }
}
