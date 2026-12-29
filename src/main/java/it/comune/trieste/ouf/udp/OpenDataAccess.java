package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.OpenDataRule.Key;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** One preview row. Save only references for a later authorization, never a grant or a copy of the source. */
final class OpenDataAccess {
  record Vertex(Map<String,Object> row,JsonNode body){
    UUID id(){return (UUID)row.get("urban_object_id");}
    UUID revision(){return (UUID)row.get("current_revision_id");}
  }
  record Hop(LotOverview.Position at,LotOverview.Step step,UUID from,UUID to,UUID relationship){
    Map<String,Object> edge(){
      return Map.of("relationship_id",relationship,"relation_iri",step.iri(),
          "source_object_id",step.inverse()?to:from,"target_object_id",step.inverse()?from:to);
    }
  }
  record Teller(UUID root,List<Hop> hops,Set<Key> inputs){}
  record Pins(String generation,Map<UUID,UUID> revisions,List<Hop> hops,List<Teller> tellers){}
  private final Map<OpenDataAccess,Set<Key>> tellers=new LinkedHashMap<>();
  private final Vertex root;
  private final Map<UUID,Vertex> vertices=new HashMap<>();
  private final List<Hop> hops=new ArrayList<>();
  private final boolean historical;

  OpenDataAccess(Vertex root,boolean historical){
    this.root=root;
    this.historical=historical;
    vertices.put(root.id(),root);
  }

  void step(Vertex from,Vertex to,LotOverview.Position at,LotOverview.Step step,Map<String,Object> edge){
    vertices.put(to.id(),to);
    hops.add(new Hop(at,step,from.id(),to.id(),(UUID)edge.get("relationship_id")));
  }

  Pins pins(){
    var revisions=new HashMap<UUID,UUID>();
    vertices.forEach((id,v)->revisions.put(id,v.revision()));
    var required=new ArrayList<Teller>();
    tellers.forEach((access,inputs)->{
      access.vertices.forEach((id,v)->revisions.put(id,v.revision()));
      required.add(new Teller(access.root.id(),access.hops,inputs));
    });
    return new Pins((String)root.row().get("visible_hash"),revisions,hops,required);
  }

  void dependsOn(OpenDataAccess teller,Set<Key> inputs){
    if(teller!=this)tellers.put(teller,inputs);
  }

  boolean sameEvidence(OpenDataAccess other){
    return this==other || historical==other.historical && vertices.equals(other.vertices) && pins().equals(other.pins());
  }

  void collect(Map<UUID,Vertex> batch){
    batch.putAll(vertices);
    for(var teller:tellers.keySet())batch.putAll(teller.vertices);
  }

  static Map<UUID,OpenDataAccess> history(OpenDataState state,OpenDataSource source,UUID edition,
                                          List<UUID> ids,Map<UUID,OpenDataParts.Lost> lost){
    var found=new HashMap<UUID,Map<UUID,Vertex>>();
    state.db.sql("""
        select root,urban_object_id,canonical_type,current_revision_id,visible_hash,
          _policy_source,_policy_job,_csv_owner,body::text lot_body from ouf_udp.open_data_excluded_history
        where edition_id=:edition and partition_id=:partition and tenant_id=:tenant and root=any(:ids)
        """).param("edition",edition).param("partition",source.data().partition()).param("tenant",source.tenant())
        .param("ids",ids.toArray(UUID[]::new)).query().listOfRows().forEach(row->{
          var v=new Vertex(row,LotServing.stored((String)row.get("lot_body")));
          found.computeIfAbsent((UUID)row.get("root"),k->new HashMap<>()).put(v.id(),v);
        });
    var result=new HashMap<UUID,OpenDataAccess>();
    found.forEach((id,vertices)->{
      var pins=JSON.convertValue(lost.get(id).evidence(),Pins.class);
      if(!vertices.containsKey(id) || !vertices.keySet().equals(pins.revisions().keySet()))return;
      var access=new OpenDataAccess(vertices.get(id),true);
      access.vertices.putAll(vertices);
      access.hops.addAll(pins.hops());
      if(pins.tellers()==null)return;
      for(var t:pins.tellers()){
        if(!vertices.containsKey(t.root()))return;
        var teller=new OpenDataAccess(vertices.get(t.root()),true);
        teller.vertices.putAll(vertices);
        teller.hops.addAll(t.hops());
        access.dependsOn(teller,t.inputs());
      }
      if(!access.pins().equals(pins))return;
      result.put(id,access);
    });
    return result;
  }

  private static final String SEARCH="urban.object.search",HISTORY="urban.object.history.read";

  /** Both cells and signals require the property and every step leading to it. */
  Set<Key> visible(LotServing lots,ServingAuthorizationContext viewer,Collection<Key> requested){
    // Publication of a teller determines whether its cells appear on this
    // row. Its classification uses its own inputs, never a recursive link.
    for(var entry:tellers.entrySet()){
      var allowed=entry.getKey().own(lots,viewer,entry.getValue());
      if(allowed==null || !allowed.containsAll(entry.getValue()))return null;
    }
    return own(lots,viewer,requested);
  }

  private Set<Key> own(LotServing lots,ServingAuthorizationContext viewer,Collection<Key> requested){
    if(historical && LotServing.ownerRow(root.row()))lots.requireReader(viewer.tenantId());
    if(!lots.visible(root.row(),root.body(),viewer,SEARCH)
        || historical && !lots.visible(root.row(),root.body(),viewer,HISTORY))return null;
    var reachable=new HashSet<OpenDataTable.End>();
    reachable.add(new OpenDataTable.End(LotOverview.START,root.id()));
    var denied=new HashSet<String>();
    var owners=new HashMap<String,List<Vertex>>();
    owners.put("record",List.of(root));
    for(var hop:hops){
      var from=vertices.get(hop.from());
      var to=vertices.get(hop.to());
      if(from==null || to==null || !reachable.contains(new OpenDataTable.End(hop.at(),hop.from()))
          || !lots.authorizedStep(from.row(),from.body(),to.row(),to.body(),hop.step().inverse(),hop.edge(),viewer)){
        denied.add(hop.step().node());
        continue;
      }
      reachable.add(new OpenDataTable.End(hop.step().end(),to.id()));
      if(hop.step().terminal())owners.computeIfAbsent(hop.step().node(),k->new ArrayList<>()).add(to);
    }
    var allowed=new HashSet<Key>();
    for(var key:requested){
      if(denied.contains(key.node()) || !owners.containsKey(key.node()))continue;
      if(owners.get(key.node()).stream().allMatch(v->LotServing.property(v.row(),v.body(),viewer,SEARCH,key.iri())
          && (!historical || v.body().path("properties").hasNonNull(key.iri())
              && LotServing.property(v.row(),v.body(),viewer,HISTORY,key.iri()))
          && ("record".equals(key.node()) || LotServing.readable(v.row(),v.body(),viewer,"urban.object.read",key.iri()))))
        allowed.add(key);
    }
    return allowed;
  }
}
