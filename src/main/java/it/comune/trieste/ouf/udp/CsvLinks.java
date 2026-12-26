package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotServing.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.udp.LotOverview.*;
import java.nio.ByteBuffer;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** Request-local CSV projection. Only the installed plan defines paths, never the caller. */
final class CsvLinks {
  static final String CONTRACT="ouf.published-data.v2";
  private static final String SEARCH="urban.object.search", READ="urban.object.read";
  private static final String RELATED="urban.object.related_search";
  private static final Comparator<UUID> ORDER=Comparator.comparing(UUID::toString);
  private final LotServing lots;
  private final JsonNode selector;
  private final ServingAuthorizationContext auth;
  private final String binding;
  private final boolean aggregate;
  private final Generation pinned;
  private final Map<UUID,Vertex> vertices=new HashMap<>();
  private final List<UUID> roots=new ArrayList<>();
  private final Map<UUID,SortedMap<String,SortedSet<UUID>>> groups=new HashMap<>();
  private final Map<String,Set<String>> projected=new HashMap<>();
  private final Set<UUID> counted=new HashSet<>();
  private final LotServing.Scalars scalars;
  private final Map<String,String> dependencies=new HashMap<>();
  private long total,linked;
  private boolean restricted;
  private UUID root,after;
  private String pathHash,previous;

  private record Vertex(Map<String,Object> row,JsonNode body){
    UUID id(){return (UUID)row.get("urban_object_id");}
    String type(){return body.path("typeCode").textValue();}
  }

  CsvLinks(LotServing lots,JsonNode selector,ServingAuthorizationContext auth,boolean aggregate){
    this.lots=lots;
    this.selector=selector;
    this.auth=auth;
    this.aggregate=aggregate;
    auth.require(aggregate?RELATED:SEARCH);
    if(!lots.linksChoice || !"HUMAN".equals(auth.principalType()))throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    binding=hash(List.of(CONTRACT,auth.tenantId(),auth.subject(),str(selector,"sourceId"),
        str(selector,"canonicalType"),str(selector,"publicationRef"),str(selector,"practiceRef")));
    if(selector.has("cursor"))decodeCursor(str(selector,"cursor"));
    scalars=lots.new Scalars(auth.tenantId());
    pinned=currentGeneration(previous);
    if(previous!=null && !previous.equals(pinned.shown()))throw changed();
  }

  private Generation currentGeneration(String prior){
    try{return lots.generation(selector,auth.tenantId());}
    catch(ResponseStatusException failure){
      if(prior!=null && failure.getStatusCode().value()==404 && lots.replaced(selector,auth))throw changed();
      throw failure;
    }
  }

  private void fence(){
    if(!pinned.equals(currentGeneration(pinned.shown())))throw changed();
  }

  // Seek positions have no authority. The digest separates identities, rows, generations and paths.
  private String token(String visible,UUID row,String path,UUID last){
    var hex=HexFormat.of();
    var b=ByteBuffer.allocate(path==null?80:129);
    b.put(hex.parseHex(visible.substring(7))).putLong(row.getMostSignificantBits()).putLong(row.getLeastSignificantBits());
    if(path!=null){
      b.put(hex.parseHex(path.substring(7))).put((byte)(last==null?0:1));
      b.putLong(last==null?0:last.getMostSignificantBits()).putLong(last==null?0:last.getLeastSignificantBits());
    }
    b.put(hex.parseHex(hash(Arrays.asList(binding,visible,row,path,last)).substring(7)));
    return Base64.getUrlEncoder().withoutPadding().encodeToString(b.array());
  }

  private static ResponseStatusException badCursor(){
    return new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_INVALID_SEARCH_REQUEST");
  }

  private void decodeCursor(String token){
    try{
      var b=ByteBuffer.wrap(Base64.getUrlDecoder().decode(token));
      if(b.remaining()!=80 && b.remaining()!=129)throw badCursor();
      byte[] digest=new byte[32];
      b.get(digest);
      previous="sha256:"+HexFormat.of().formatHex(digest);
      root=new UUID(b.getLong(),b.getLong());
      if(b.remaining()>32){
        b.get(digest);
        pathHash="sha256:"+HexFormat.of().formatHex(digest);
        if(b.get()==1)after=new UUID(b.getLong(),b.getLong());
      }
      if(!token(previous,root,pathHash,after).equals(token))throw badCursor();
    }catch(IllegalArgumentException malformed){throw badCursor();}
  }

  private boolean property(Vertex v,String capability,String iri){return LotServing.property(v.row,v.body,auth,capability,iri);}

  private boolean visibleRoot(Vertex v){
    var names=v.body.path("properties").fieldNames();
    while(names.hasNext())if(property(v,aggregate?RELATED:SEARCH,names.next()))return true;
    return false;
  }

  private void load(){
    if(pinned.represented()<1 || pinned.represented()>lots.csvMaxRows)throw invisible();
    var mapping=read(lots.db.sql("""
        select jsonb_build_object('include',p.bundle->'include','nodes',p.bundle->'nodes',
          'projections',p.bundle->'projections','dependencies',coalesce(g.document->'dependencies','{}'))::text
        from ouf_udp.lot_profile p join ouf_udp.lot_candidate c using(bundle_ref)
        join ouf_udp.lot_generation g on g.candidate_id=c.id
        where p.bundle_ref=:ref and p.tenant_id=:tenant and g.visible_hash=:hash
        """).param("ref",str(selector,"publicationRef")).param("tenant",auth.tenantId()).param("hash",pinned.visibleHash())
        .query(String.class).optional().orElseThrow(LotServing::invisible));
    mapping.path("dependencies").properties().forEach(e->dependencies.put(e.getKey(),e.getValue().textValue()));
    for(var leaf:mapping.path("include")){
      if(CsvLocalKey.technical(leaf))continue;
      var target=leaf.get("target");
      projected.computeIfAbsent(str(target,"node"),k->new HashSet<>()).add(str(target,"propertyIri"));
    }
    int size=Math.min(50,selector.path("pageSize").asInt(50));
    var plan=plan(mapping,selector);
    var overview=LotOverview.of(lots,selector,pinned,auth);
    JsonNode rules=null;
    LotServing.Seek seek=null;
    if(overview!=null){
      rules=overview.access().path("relations");
      total=overview.rows(aggregate?RELATED:SEARCH);
      if(aggregate && total>0){
        var links=overview.links(plan,RELATED);
        if(links.isPresent()){
          linked=links.getAsLong();
          return;
        }
      }
      // Only the rows of the page, or the one whose path goes on.
      if(!aggregate)seek=pathHash==null?new LotServing.Seek(root,size+1):new LotServing.Seek(before(root),1);
    }
    var all=lots.roots(selector,auth,pinned,false,seek).iterator();
    boolean open=overview==null || total>0;
    while(open && more(all)){
      var row=all.next();
      var v=new Vertex(row,stored((String)row.get("lot_body")));
      if(rules==null)rules=v.body.path("columnAccess").path("relations");
      open=seek==null || pathHash==null;
      if(!visibleRoot(v))continue;
      if(overview==null)total++;
      if(aggregate || (pathHash!=null?root.equals(v.id()):
          (root==null || ORDER.compare(v.id(),root)>0) && roots.size()<=size)){
        vertices.put(v.id(),v);
        roots.add(v.id());
      }
      // The links are counted a page at a time: only their identifiers remain.
      if(aggregate && roots.size()==lots.roots)follow(plan,rules);
      open&=seek==null || roots.size()<=size;
    }
    if(total==0 || pathHash!=null && roots.isEmpty()){fence();throw invisible();}
    // A reader who can never open a link is told so: an empty cell would look like missing data.
    boolean denied=!auth.capabilities().contains("urban.relationship.read");
    for(var node:mapping.path("nodes"))for(var hop:node.path("path")){
      restricted|=denied || !"OPEN".equals(rules.path(str(hop,"propertyIri")).path("label").textValue());
    }
    if(aggregate)follow(plan,rules);
    else if(!roots.isEmpty() && !rules.isEmpty())traverse(plan,roots.subList(0,Math.min(size,roots.size())));
  }

  /** A generation replaced while it is read is a change, not an absence. */
  private boolean more(Iterator<Map<String,Object>> rows){
    try{return rows.hasNext();}
    catch(ResponseStatusException incomplete){
      fence();
      throw incomplete;
    }
  }

  /** The identifier just before this one, in the order of PostgreSQL. Null before the first. */
  private static UUID before(UUID id){
    long low=id.getLeastSignificantBits(),high=id.getMostSignificantBits();
    return low==0 && high==0?null:new UUID(low==0?high-1:high,low-1);
  }

  private void follow(Map<Position,List<Step>> plan,JsonNode rules){
    if(!roots.isEmpty() && !rules.isEmpty())traverse(plan,roots);
    roots.clear();
    vertices.clear();
  }

  private record Visit(UUID root,Position position,UUID object){}

  static Map<Position,List<Step>> plan(JsonNode mapping,JsonNode selector){
    var nodes=index(mapping.get("nodes"),"id");
    var children=new HashMap<Position,List<Step>>();
    for(var projection:mapping.get("projections")){
      String node=str(projection,"node");
      int step=projection.get("step").intValue();
      if(step==0)continue;
      var plan=nodes.get(node);
      var hop=plan.get("path").get(step-1);
      var parent=step==1?new Position(str(plan,"parent"),0):new Position(node,step-1);
      String type=hop.has("recordGroup")?str(selector,"canonicalType"):str(projection,"typeCode");
      children.computeIfAbsent(parent,k->new ArrayList<>()).add(new Step(node,step,type,
          str(hop,"propertyIri"),"INVERSE".equals(str(hop,"direction")),step==plan.get("path").size()));
    }
    return children;
  }

  private void traverse(Map<Position,List<Step>> children,List<UUID> selected){
    var start=LotOverview.START;
    if(!children.containsKey(start))return;
    var frontier=new LinkedHashSet<Visit>();
    for(UUID id:selected)frontier.add(new Visit(id,start,id));
    while(!frontier.isEmpty()){
      var ids=new HashSet<UUID>();
      for(var visit:frontier)ids.add(visit.object);
      var edges=loadEdges(ids);
      var next=new LinkedHashSet<Visit>();
      for(var visit:frontier){
        var from=vertices.get(visit.object);
        for(var edge:edges.getOrDefault(visit.object,List.of())){
          for(var step:children.get(visit.position)){
            if(!step.iri().equals(edge.get("relation_iri")))continue;
            var id=(UUID)edge.get(step.inverse()?"source_object_id":"target_object_id");
            var to=vertices.get(id);
            if(to==null || !step.type().equals(to.type())
                || !lots.authorizedStep(from.row,from.body,to.row,to.body,step.inverse(),edge,auth))continue;
            if(aggregate){
              if(anyReadable(to.row,to.body,auth,RELATED))counted.add((UUID)edge.get("relationship_id"));
              else if(!bridge(to.row,to.body,auth,step.iri()))continue;
            }else if(step.terminal() && (pathHash==null || pathHash.equals(hash(step.node())))){
              groups.computeIfAbsent(visit.root,k->new TreeMap<>())
                  .computeIfAbsent(step.node(),k->new TreeSet<>(ORDER)).add(id);
            }
            if(children.containsKey(step.end()))next.add(new Visit(aggregate?id:visit.root,step.end(),id));
          }
        }
      }
      frontier=next;
    }
  }

  // One frontier per depth, never one query per row. Load a shared vertex only once.
  private Map<UUID,List<Map<String,Object>>> loadEdges(Set<UUID> ids){
    var adjacency=new HashMap<UUID,List<Map<String,Object>>>();
    var missing=new HashSet<UUID>();
    var frontier=new ArrayList<>(ids);
    for(int start=0;start<frontier.size();start+=10000){
      var batch=frontier.subList(start,Math.min(start+10000,frontier.size()));
      var edges=lots.db.sql("""
        select e.relationship_id,e.source_object_id,e.relation_iri,e.target_object_id
        from (
          select relationship_id,source_object_id,relation_iri,target_object_id from ouf_udp.lot_edge where visible_hash=:h
          union all
          select relationship_id,source_object_id,relation_iri,target_object_id from ouf_udp.codelist_visible_edge where visible_hash=:h
          union all
          select relationship_id,source_object_id,relation_iri,target_object_id from ouf_udp.lot_link where visible_hash=:h
        ) e where source_object_id in (:ids) or target_object_id in (:ids)
        """).param("h",pinned.visibleHash()).param("ids",batch).query().listOfRows();
      var anchors=new HashSet<>(batch);
      for(var edge:edges)for(String side:List.of("source_object_id","target_object_id")){
        UUID id=(UUID)edge.get(side);
        if(anchors.contains(id))adjacency.computeIfAbsent(id,k->new ArrayList<>()).add(edge);
        if(!vertices.containsKey(id))missing.add(id);
      }
    }
    // Bound the number of bind parameters even on wide graphs.
    var pending=new ArrayList<>(missing);
    for(int start=0;start<pending.size();start+=10000){
      var batch=pending.subList(start,Math.min(start+10000,pending.size()));
      // A grouped lot keeps them as rows: read only those met.
      lots.db.sql("""
          select urban_object_id::text,dependency_hash from ouf_udp.lot_dependency where visible_hash=:h and urban_object_id in (:met)
          """).param("h",pinned.visibleHash()).param("met",batch).query(rs->{dependencies.put(rs.getString(1),rs.getString(2));});
      var rows=lots.visibleRows(lots.rows("""
           and bundle_ref=:ref and urban_object_id in (:ids) and visible_hash=any(:homes)
          """,auth,false).param("ref",str(selector,"publicationRef")).param("ids",batch).param("homes",homes(batch)),auth);
      for(var row:rows){
        var vertex=new Vertex(row,stored((String)row.get("lot_body")));
        String expected=dependencies.getOrDefault(vertex.id().toString(),pinned.visibleHash());
        if(expected.equals(row.get("visible_hash")))vertices.put(vertex.id(),vertex);
      }
    }
    return adjacency;
  }

  private String[] homes(List<UUID> objects){
    var homes=new TreeSet<>(Set.of(pinned.visibleHash()));
    for(UUID id:objects)if(dependencies.containsKey(id.toString()))homes.add(dependencies.get(id.toString()));
    return homes.toArray(String[]::new);
  }

  JsonNode count(){
    load();
    fence();
    return JSON.createObjectNode().put("unit","LINKS").put("count",Math.toIntExact(linked+counted.size()));
  }

  private ObjectNode object(Vertex vertex,String node,boolean linked){
    var object=JSON.createObjectNode().put("id",vertex.id().toString());
    var properties=object.putArray("properties");
    var names=new TreeSet<String>();
    vertex.body.path("properties").fieldNames().forEachRemaining(names::add);
    for(String iri:names){
      // A recordGroup can alias a root. Only fields actually mapped to this path belong here.
      if(linked && !projected.getOrDefault(node,Set.of()).contains(iri))continue;
      if(!property(vertex,SEARCH,iri)
          || linked && !readable(vertex.row,vertex.body,auth,READ,iri))continue;
      var value=scalars.scalar(vertex.body.get("properties").get(iri),(String)vertex.row.get("visible_hash"));
      properties.addObject().put("node",node).put("propertyIri",iri).set("value",value);
    }
    return object;
  }

  private static ResponseStatusException oversized(){
    return new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,ROW_TOO_LARGE);
  }

  // Reserve one seek token per readable group before filling it. A large linked object
  // can therefore start its own continuation without forcing the root to be repeated.
  private ObjectNode row(UUID id,int budget){
    var item=pathHash==null?object(vertices.get(id),"record",false):JSON.createObjectNode().put("id",id.toString());
    var list=item.putArray("groups");
    var candidates=new LinkedHashMap<String,List<ObjectNode>>();
    for(var entry:groups.getOrDefault(id,Collections.emptySortedMap()).entrySet()){
      String path=entry.getKey();
      var objects=new ArrayList<ObjectNode>();
      for(UUID key:entry.getValue()){
        if(after!=null && ORDER.compare(key,after)<=0)continue;
        var value=object(vertices.get(key),path,true);
        if(value.path("properties").isEmpty())continue;
        objects.add(value);
        if(objects.size()>50)break;
      }
      if(objects.isEmpty())continue;
      candidates.put(path,objects);
      list.addObject().put("path",path).put("nextCursor",token(pinned.shown(),id,hash(path),null)).putArray("objects");
    }
    if(pathHash!=null && list.isEmpty()){fence();throw invisible();}
    int used=jsonBytes(item);
    for(var group:list){
      String path=str(group,"path");
      var objects=candidates.get(path);
      var shown=((ObjectNode)group).withArray("objects");
      int saved=jsonBytes(group.get("nextCursor"))-4;
      for(var value:objects){
        boolean last=shown.size()+1==objects.size();
        int bytes=jsonBytes(value)+(shown.isEmpty()?0:1)-(last?saved:0);
        if(shown.size()==50 || used+bytes>budget)break;
        shown.add(value);
        used+=bytes;
        if(last)((ObjectNode)group).putNull("nextCursor");
        else ((ObjectNode)group).put("nextCursor",token(pinned.shown(),id,hash(path),UUID.fromString(str(value,"id"))));
      }
      if(pathHash!=null && shown.isEmpty())throw oversized();
    }
    return item;
  }

  JsonNode page(){
    load();
    var result=JSON.createObjectNode().put("contract",CONTRACT).put("publicationRef",str(selector,"publicationRef"))
        .put("visibleHash",pinned.shown()).put("count",total).put("heldRows",pinned.heldRows())
        .put("linksRestricted",restricted).putNull("nextCursor");
    var items=result.putArray("items");
    int used=jsonBytes(result);
    int size=Math.min(50,selector.path("pageSize").asInt(50));
    for(UUID id:roots){
      if(items.size()==size)break;
      String next=items.size()+1<roots.size()?token(pinned.shown(),id,null,null):null;
      int remaining=PAGE_BYTES-used-(items.isEmpty()?0:1)-(jsonBytes(next)-4);
      var item=row(id,remaining);
      int bytes=jsonBytes(item);
      if(bytes>remaining){
        if(items.isEmpty())throw oversized();
        break;
      }
      used+=bytes+(items.isEmpty()?0:1);
      items.add(item);
      result.put("nextCursor",next);
    }
    fence();
    return result;
  }
}

