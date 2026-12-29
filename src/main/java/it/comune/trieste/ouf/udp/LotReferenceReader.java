package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotReferences.*;
import static it.comune.trieste.ouf.udp.LotServing.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** One authorized snapshot for either public interface. The inverted index is
 * private: it suggests candidates, never proves readability or a unique match. */
final class LotReferenceReader implements Lookup {
  private final LotServing lots;
  private final ServingAuthorizationContext auth;
  private final String capability;
  private final Map<Plan,String> indexes=new LinkedHashMap<>();
  private final Map<Obj,Optional<Map<String,Object>>> rows=new HashMap<>();
  private final Map<String,String> versions=new HashMap<>();
  private record Wanted(Plan plan,List<String> key){}
  private final Map<Wanted,List<Obj>> offers=new HashMap<>();
  private static final String READ="urban.object.read";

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

  List<Match> matches(Map<String,Object> origin,boolean inbound){
    var db=lots.db;
    var active=db.sql("""
        select active::text from ouf_udp.lot_reference_install
        where tenant_id=:tenant and active#>>'{rule,attiva}'='true' order by rule_id
        """).param("tenant",auth.tenantId()).query(String.class).list();
    if(active.isEmpty())return List.of();
    var partitions=new HashSet<String>();
    for(String spec:active){
      var index=LotReferenceIndex.parse(LotContract.read(spec));
      indexes.put(index.plan(),index.id());
      partitions.add(index.plan().rule().from());
      partitions.add(index.plan().rule().to());
    }
    db.sql("""
        select partition_id,visible_hash from ouf_udp.lot_current
        where tenant_id=:tenant and partition_id=any(:parts)
        """).param("tenant",auth.tenantId()).param("parts",partitions.toArray(String[]::new))
        .query(rs->{versions.put(rs.getString(1),rs.getString(2));});
    String list=versions.entrySet().stream().filter(e->e.getValue().equals(origin.get("visible_hash")))
        .map(Map.Entry::getKey).findFirst().orElse(null);
    if(list==null)return List.of();
    var anchor=new Obj(list,(UUID)origin.get("urban_object_id"));
    rows.put(anchor,Optional.of(origin));
    var graph=around(anchor,List.copyOf(indexes.keySet()),this);
    var result=new ArrayList<Match>();
    for(var edge:graph.certain()){
      if(!anchor.equals(inbound?edge.target():edge.source()))continue;
      var other=rows.get(edge.opposite(anchor)).orElseThrow();
      result.add(new Match(edge.id(),edge.source().id(),edge.relation(),graph.inverse(edge),edge.target().id(),
          (String)other.get("canonical_type")));
    }
    return result;
  }

  private static final String CITATIONS="""
      select l.origin,l.original::text,l.canonical::text,d.version,d.target_list,d.target
      from ouf_udp.lot_open_link l
      left join lateral (
        select version,target_list,target from ouf_udp.lot_reference_decision d
        where d.tenant_id=:tenant and d.rule_id=:rule and d.origin_list=:src and d.origin=l.origin
          and d.fingerprint=md5(l.original::text) and d.original=l.original order by version desc limit 1
      ) d on true
      where l.visible_hash=:h and l.plan=:plan and not l.offered and
      """;

  public Collection<Citation> citations(Plan p,Obj near){
    var r=p.rule();
    if(!versions.containsKey(r.from()) || !versions.containsKey(r.to()))return List.of();
    var found=new LinkedHashSet<Citation>();
    if(near.list().equals(r.from()))read(p,near,"l.origin=:id",found);
    if(near.list().equals(r.to())){
      read(p,near,"""
          (l.key_hash,l.canonical) in (select key_hash,canonical from ouf_udp.lot_open_link
            where visible_hash=:other and plan=:plan and offered and origin=:id)
          """,found);
      read(p,near,"""
          l.origin in (select origin from ouf_udp.lot_reference_decision
            where tenant_id=:tenant and rule_id=:rule and origin_list=:src and target_list=:dest and target=:id)
          and d.target_list=:dest and d.target=:id
          """,found);
    }
    return found;
  }

  private void read(Plan p,Obj near,String predicate,Set<Citation> found){
    var r=p.rule();
    var query=lots.db.sql(CITATIONS+predicate).param("tenant",auth.tenantId()).param("rule",r.id())
        .param("src",r.from()).param("h",versions.get(r.from())).param("plan",indexes.get(p)).param("id",near.id());
    if(predicate.contains(":other"))query.param("other",versions.get(r.to()));
    if(predicate.contains(":dest"))query.param("dest",r.to());
    query.query(rs->{
      var origin=new Obj(r.from(),rs.getObject(1,UUID.class));
      var text=new ArrayList<JsonNode>();
      stored(rs.getString(2)).forEach(text::add);
      var key=new ArrayList<String>();
      if(rs.getString(3)!=null)stored(rs.getString(3)).forEach(x->key.add(x.asText()));
      var choice=rs.getObject(4)==null?null:new Choice(rs.getString(5)==null?null:new Obj(rs.getString(5),rs.getObject(6,UUID.class)));
      found.add(new Citation(origin,new Token(text,key.isEmpty()?null:key),choice));
    });
  }

  public Collection<Obj> candidates(Plan p,Token token){
    String list=p.rule().to();
    return offers.computeIfAbsent(new Wanted(p,token.key()),ignored->lots.db.sql("""
        select origin from ouf_udp.lot_open_link
        where visible_hash=:h and plan=:plan and offered
          and key_hash='sha256:'||encode(sha256(convert_to(cast(:key as jsonb)::text,'UTF8')),'hex')
          and canonical=cast(:key as jsonb)
        """).param("h",versions.get(list)).param("plan",indexes.get(p))
        .param("key",LotContract.JSON.valueToTree(token.key()).toString())
        .query((rs,n)->new Obj(list,rs.getObject(1,UUID.class))).list());
  }

  private Optional<Map<String,Object>> row(Obj obj){
    return rows.computeIfAbsent(obj,o->lots.rows(" and visible_hash=:h and urban_object_id=:id",auth,false,
        q->q.param("h",versions.get(o.list())).param("id",o.id())).stream().findFirst());
  }

  public boolean permitted(Plan p,Obj who,Obj target){
    var r=p.rule();
    var cited=row(target);
    var citing=row(who);
    if(cited.isEmpty() || citing.isEmpty() || p.key()==null
        || !p.key().type().equals(cited.get().get("canonical_type")))return false;
    var edge=r.edge(who,target);
    Map<String,Object> view=Map.of("relationship_id",edge.id(),"source_object_id",edge.source().id(),
        "target_object_id",edge.target().id(),"relation_iri",edge.relation());
    return endpoint(citing.get(),r.columns(),view,r.reversed()) && endpoint(cited.get(),p.key().fields(),view,!r.reversed());
  }

  private boolean endpoint(Map<String,Object> row,List<String> fields,Map<String,Object> edge,boolean inbound){
    var body=stored((String)row.get("lot_body"));
    var id=row.get("urban_object_id");
    boolean columns=body.has("columnAccess");
    for(String field:fields){
      if(!property(row,body,auth,READ,field))return false;
      if(!columns && !lots.permits(row,auth,READ,"object",id,
          Map.of("propertyIri",field,"revisionRef",row.get("current_revision_id").toString())))return false;
    }
    if(row.get("_model")!=null && !lots.db.sql("""
        select exists(select from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
          join ouf_udp.lot_model m on m.bundle_ref=c.bundle_ref
          left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
          where g.visible_hash=:h and jsonb_exists(ouf_udp.model_allowed(m.links,v.links),:iri))
        """).param("h",row.get("visible_hash")).param("iri",edge.get("relation_iri")).query(Boolean.class).single())return false;
    return lots.readEnd(row,body,inbound,edge,auth,capability,true);
  }
}
