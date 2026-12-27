package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/**
 * What a reader can see of a whole generation, from its classes (LotClasses) and never from its objects: how many rows,
 * which columns, how many links. The rules are those of LotServing, asked once for each class.
 *
 * There is none, and each object must be read, when a policy names single objects or the generation has no classes.
 */
final class LotOverview {
  /** How many objects of a class show something to this reader. */
  private enum Extent {NONE,SOME,ALL}
  private record Kind(UUID id,String type,long objects,JsonNode body,Set<Integer> present,Set<Integer> always,Map<String,Object> row){}
  private record Asked(UUID kind,String capability){}
  private record Links(Kind source,String iri,Kind target,long count){}

  /** The path of the installed plan: a step goes from a position to the next one. */
  record Position(String node,int step){}
  record Step(String node,int step,String type,String iri,boolean inverse,boolean terminal){
    Position end(){return new Position(node,terminal?0:step);}
  }
  static final Position START=new Position("record",0);

  // A resource with one of these attributes, or with its identifier, is a single object or a single link.
  private static final Set<String> SINGLE=Set.of("revisionRef","sourceObjectRef","targetObjectRef");
  private static final String READ="urban.object.read";

  private final LotServing lots;
  private final ServingAuthorizationContext auth;
  private final String visible,type;
  private final List<String> names;
  private final Map<UUID,Kind> kinds=new LinkedHashMap<>();
  private final Map<Asked,Set<Integer>> readable=new HashMap<>();
  // Values added to published objects by the answers to the doubts.
  private final boolean projected;

  /** Null when there is none. */
  static LotOverview of(LotServing lots,JsonNode selector,LotServing.Generation pinned,ServingAuthorizationContext auth){
    // The part summaries cover the deliveries only. With carried objects, scan the authorized generation.
    if(pinned.kept()>0 || !uniform(lots,auth))return null;
    var classes=new ArrayList<Kind>();
    lots.db.sql("select class,type_code,objects,body::text,present,always from ouf_udp.lot_class where visible_hash=:h order by class")
        .param("h",pinned.visibleHash()).query(rs->{
          classes.add(new Kind(rs.getObject("class",UUID.class),rs.getString("type_code"),rs.getLong("objects"),read(rs.getString("body")),
              Set.of((Integer[])rs.getArray("present").getArray()),Set.of((Integer[])rs.getArray("always").getArray()),new HashMap<>()));
        });
    if(classes.isEmpty())return null;
    var found=new LotOverview(lots,selector,pinned,auth,classes);
    if(!lots.live(Map.of("visible_hash",pinned.visibleHash()),auth)
        || found.roots().stream().mapToLong(Kind::objects).sum()!=pinned.roots())throw LotServing.invisible();
    return found;
  }

  private static boolean uniform(LotServing lots,ServingAuthorizationContext auth){
    if(auth.owner()==null)return true;
    if(lots.policy==null)return false;
    try{
      return lots.policy.currentSnapshot().bundle().grants().stream().map(g->g.constraints()).filter(Objects::nonNull)
          .filter(c->c.resourceType()==null || Set.of("object","relationship").contains(c.resourceType()))
          .noneMatch(c->c.resourceId()!=null || !Collections.disjoint(c.resourceAttributes().keySet(),SINGLE));
    }catch(SecurityException unreadable){return false;}
  }

  private LotOverview(LotServing lots,JsonNode selector,LotServing.Generation pinned,ServingAuthorizationContext auth,List<Kind> classes){
    this.lots=lots;
    this.auth=auth;
    visible=pinned.visibleHash();
    type=str(selector,"canonicalType");
    var whole=lots.db.sql("""
        select (p.bundle->'include')::text include,p.source_id,c.lot->>'ingestionRunId' run_id,
          (first.body->'columnAccess')::text access,
          exists(select from ouf_udp.codelist_projection x where x.visible_hash=g.visible_hash) projected
        from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
        join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref
        -- The same for every object of a generation: one of them tells what may be seen now.
        cross join lateral (select o.body from ouf_udp.lot_visible_object o where o.visible_hash=g.visible_hash limit 1) first
        where g.visible_hash=:h
        """).param("h",visible).query().listOfRows().stream().findFirst().orElseThrow(LotServing::invisible);
    names=LotClasses.names(read((String)whole.get("include")));
    projected=(Boolean)whole.get("projected");
    var access=whole.get("access")==null?null:read((String)whole.get("access"));
    for(var kind:classes){
      if(access!=null)((com.fasterxml.jackson.databind.node.ObjectNode)kind.body()).set("columnAccess",access);
      kind.row().putAll(Map.of("urban_object_id",LotClasses.ANY,"current_revision_id",LotClasses.ANY,"canonical_type",str(kind.body(),"classIri"),
          "_policy_source",whole.get("source_id"),"_policy_job",whole.get("run_id")));
      kinds.put(kind.id(),kind);
    }
  }

  JsonNode access(){return kinds.values().iterator().next().body().path("columnAccess");}
  private List<Kind> roots(){return kinds.values().stream().filter(k->k.type().equals(type)).toList();}

  /** Every property that the reader may see in an object of this class, whether an object has it or not. */
  private Set<Integer> readable(Kind kind,String capability){
    return readable.computeIfAbsent(new Asked(kind.id(),capability),k->{
      var places=new TreeSet<Integer>();
      for(int i=0;i<names.size();i++)if(LotServing.property(kind.row(),kind.body(),auth,capability,names.get(i)))places.add(i);
      return places;
    });
  }
  private Extent extent(Kind kind,String capability){
    var readable=readable(kind,capability);
    if(readable.isEmpty())return Extent.NONE;
    if(!Collections.disjoint(readable,kind.always()))return Extent.ALL;
    return projected || !Collections.disjoint(readable,kind.present())?Extent.SOME:Extent.NONE;
  }

  /** Whether the reader may see one of the columns that the plan gives to these objects, full or empty. */
  private boolean entitled(Kind kind,String capability){
    var own=lots.planned(visible).of(kind.type());
    return readable(kind,capability).stream().map(names::get).anyMatch(own::contains);
  }
  /** Those that are there for this reader (LotServing.visible). */
  private Extent seen(Kind kind,String capability){
    return kind.type().equals(type) && entitled(kind,capability)?Extent.ALL:extent(kind,capability);
  }
  /** Those that a link goes through (LotServing.passes). */
  private Extent passing(Kind kind,String capability,String relation){
    return LotServing.open(kind.body(),relation) && entitled(kind,capability)?Extent.ALL:seen(kind,capability);
  }

  /** Readable roots only. Held rows belong to the pinned generation, independent of the reader's grants. */
  long rows(String capability){
    long rows=0;
    for(var kind:roots())rows+=switch(seen(kind,capability)){
      case NONE->0;
      case ALL->kind.objects();
      case SOME->some(kind,readable(kind,capability));
    };
    return rows;
  }
  private long some(Kind kind,Set<Integer> readable){
    long rows=lots.db.sql("""
        select coalesce(sum(objects),0)::bigint from ouf_udp.lot_presence
        where visible_hash=:h and class=:class and present && cast(:readable as integer[])
        """).param("h",visible).param("class",kind.id()).param("readable",readable.toArray(Integer[]::new)).query(Long.class).single();
    if(projected)rows+=lots.db.sql("""
        select count(distinct p.urban_object_id) from ouf_udp.codelist_authorized_projection p
        join ouf_udp.lot_object o on o.visible_hash=p.visible_hash and o.urban_object_id=p.urban_object_id
        where p.visible_hash=:h and o.class=:class and p.iri=any(:readable)
          and not exists(select from jsonb_object_keys(o.body->'properties') own(iri) where own.iri=any(:readable))
        """).param("h",visible).param("class",kind.id()).param("readable",texts(readable)).query(Long.class).single();
    return rows;
  }
  private String[] texts(Set<Integer> places){return places.stream().map(names::get).toArray(String[]::new);}

  /** The columns with at least one value that the reader may see. */
  Set<String> columns(String capability){
    var columns=new TreeSet<String>();
    for(var kind:roots())for(int place:readable(kind,capability))if(kind.present().contains(place))columns.add(names.get(place));
    if(projected)for(var kind:roots()){
      var missing=readable(kind,capability).stream().map(names::get).filter(iri->!columns.contains(iri)).toArray(String[]::new);
      columns.addAll(lots.db.sql("""
          select x.iri from unnest(cast(:missing as text[])) x(iri) where exists(
            select from ouf_udp.codelist_authorized_projection p
            join ouf_udp.lot_object o on o.visible_hash=p.visible_hash and o.urban_object_id=p.urban_object_id
            where p.visible_hash=:h and p.iri=x.iri and o.class=:class offset 0)
          """).param("missing",missing).param("h",visible).param("class",kind.id()).query(String.class).list());
    }
    return columns;
  }

  /**
   * How many links the reader can follow from the rows of the file. A link exists only below the row that made it, so when
   * a step of the plan is open for every object that has it, all its links are reached. Empty when a step is open for some
   * objects only, or when links wait for a value or end in another generation: then each one must be followed.
   * Open record references have no endpoint and never enter the link classes or the traversal.
   */
  OptionalLong links(Map<Position,List<Step>> plan,String capability){
    if(lots.db.sql("""
        select exists(select from ouf_udp.lot_waiting_edge where visible_hash=:h) or exists(select from ouf_udp.lot_link where visible_hash=:h)
        """).param("h",visible).query(Boolean.class).single())return OptionalLong.empty();
    var links=new ArrayList<Links>();
    lots.db.sql("select source_class,relation_iri,target_class,links from ouf_udp.lot_link_class where visible_hash=:h")
        .param("h",visible).query(rs->{
          links.add(new Links(kinds.get(rs.getObject(1,UUID.class)),rs.getString(2),kinds.get(rs.getObject(3,UUID.class)),rs.getLong(4)));
        });
    var open=new IdentityHashMap<Links,Boolean>();
    if(!follow(plan,START,type,true,links,open,capability))return OptionalLong.empty();
    return OptionalLong.of(open.entrySet().stream().filter(Map.Entry::getValue).mapToLong(e->e.getKey().count()).sum());
  }
  private boolean follow(Map<Position,List<Step>> plan,Position at,String from,boolean reached,List<Links> links,
                         Map<Links,Boolean> open,String capability){
    for(var step:plan.getOrDefault(at,List.of())){
      var answers=new HashSet<Boolean>();
      for(var link:links){
        var near=step.inverse()?link.target():link.source();
        var far=step.inverse()?link.source():link.target();
        if(!link.iri().equals(step.iri()) || !near.type().equals(from) || !far.type().equals(step.type()))continue;
        // A row that shows nothing is not in the table: only the elements below a row are passed through.
        boolean hidden=at.equals(START) && seen(near,capability)==Extent.NONE;
        var allowed=!reached || hidden?Boolean.FALSE:allowed(near,far,link,step.inverse(),capability);
        if(allowed==null)return false;
        // A link to an element that is only passed through is followed, not counted.
        if(allowed && seen(far,capability)==Extent.SOME)return false;
        boolean counted=allowed && seen(far,capability)!=Extent.NONE;
        // The same link met by two steps, of which only one is open.
        if(open.getOrDefault(link,counted)!=counted)return false;
        open.put(link,counted);
        answers.add(allowed);
      }
      if(answers.isEmpty())continue;
      if(answers.size()>1 && plan.containsKey(step.end()))return false;
      if(!follow(plan,step.end(),step.type(),answers.contains(true),links,open,capability))return false;
    }
    return true;
  }
  /** Null when it depends on the single object. */
  private Boolean allowed(Kind near,Kind far,Links link,boolean inverse,String capability){
    boolean single=false;
    for(var kind:List.of(near,far)){
      var extents=EnumSet.of(passing(kind,capability,link.iri()),passing(kind,READ,link.iri()));
      if(extents.contains(Extent.NONE)){
        // Only an element without values is passed through.
        if(!kind.always().isEmpty() || !LotServing.bridge(kind.row(),kind.body(),auth,link.iri()))return false;
        single|=projected || !kind.present().isEmpty();
      }else single|=extents.contains(Extent.SOME);
    }
    var edge=Map.<String,Object>of("relationship_id",LotClasses.ANY,"source_object_id",LotClasses.ANY,"relation_iri",link.iri(),
        "target_object_id",LotClasses.ANY);
    if(!lots.endpoint(near.row(),near.body(),inverse?"target":"source",edge,auth)
        || !lots.endpoint(far.row(),far.body(),inverse?"source":"target",edge,auth))return false;
    return single?null:true;
  }
}
