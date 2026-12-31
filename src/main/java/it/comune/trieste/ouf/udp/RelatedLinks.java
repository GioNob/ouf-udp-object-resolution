package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotServing.*;
import static it.comune.trieste.ouf.udp.RelatedSearchService.*;
import it.comune.trieste.ouf.udp.LotReferenceReader.Match;
import java.sql.Types;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Merge two authorized streams. A stop in the stored scan proves only a prefix,
 * even when calculated matches are already available beyond that prefix. */
final class RelatedLinks {
  private static final String SEARCH="urban.object.related_search";
  private static final Comparator<Hit> ORDER=Comparator.comparing(Hit::canonicalType)
      .thenComparing(h->h.urbanObjectId().toString()).thenComparing(h->h.relationshipId().toString());
  private final LotServing lots;
  private final Map<String,Object> origin;
  private final ServingAuthorizationContext auth;
  private final LogicalQueryPlan plan;
  private final boolean inbound;
  private final String anchor,opposite;
  private final TreeMap<Hit,Match> best=new TreeMap<>(ORDER);

  RelatedLinks(LotServing lots,Map<String,Object> origin,ServingAuthorizationContext auth,LogicalQueryPlan plan){
    this.lots=lots;
    this.origin=origin;
    this.auth=auth;
    this.plan=plan;
    inbound=plan.direction()==Direction.INBOUND;
    anchor=inbound?"target_object_id":"source_object_id";
    opposite=inbound?"source_object_id":"target_object_id";
  }

  private Hit key(Match match){return new Hit(match.id(),match.other(inbound),match.type());}

  private void keep(Match match){
    best.put(key(match),match);
    if(best.size()>plan.maxResults()+1)best.pollLastEntry();
  }

  LinkPage page(Hit after){
    if(!lots.readableAnchor(origin,auth))throw invisible();
    var reader=lots.references?new LotReferenceReader(lots,auth,SEARCH):null;
    if(reader!=null)reader.matches(origin,inbound,match->{
      if(!plan.targetTypes().contains(match.type()) ||
          !(plan.relationIri().equals(match.relation()) || inbound && plan.relationIri().equals(match.inverse())))return;
      // Include the entire authorized stream, even matches before the seek or evicted from the page.
      projection=LotContract.hash(List.of(projection,match.type(),match.other(inbound).toString(),match.id().toString()));
      if(after==null || ORDER.compare(key(match),after)>0)keep(match);
    },ignored->{});
    if(reader!=null)projection=LotContract.hash(Arrays.asList(projection,reader.dependencies(plan.relationIri(),inbound)));
    var stored=reader!=null && reader.manages(plan.relationIri())
        ?new AuthorizedPage<Match,Hit>(List.of(),null,false):stored(after);
    if(!lots.live(origin,auth))throw invisible();
    stored.items().forEach(this::keep);
    if(stored.partial())best.tailMap(stored.next(),false).clear();
    boolean overflow=best.size()>plan.maxResults();
    if(overflow)best.pollLastEntry();
    boolean stopped=stored.partial() && !overflow;
    return new LinkPage(List.copyOf(best.values()),overflow || stored.next()!=null,stopped,
        stopped?stored.next():null,projection);
  }

  private String projection="";

  private AuthorizedPage<Match,Hit> stored(Hit after){
    var generations=query("""
        select distinct jsonb_build_array(o.visible_hash,pv.state_hash)::text as generation
        ""","order by generation").query(String.class).list();
    projection=LotContract.hash(List.of(projection,generations));
    var body=LotServing.stored((String)origin.get("lot_body"));
    return AuthorizedPage.<Map<String,Object>,Hit,Match>scan(plan.maxResults(),after,Math.max(64,plan.maxResults()+1),
        this::block,this::position,rows->{
          var allowed=new HashMap<Hit,Match>();
          lots.authorizeStored(origin,body,inbound,auth,SEARCH,plan.relationIri()::equals,
              (match,row)->allowed.put(key(match),match),ignored->{},rows);
          return row->allowed.get(position(row));
        },window->false);
  }

  private Hit position(Map<String,Object> row){
    return new Hit((UUID)row.get("relationship_id"),(UUID)row.get(opposite),(String)row.get("canonical_type"));
  }

  // The target type rank follows the sorted logical plan, independently of database collation.
  private List<Map<String,Object>> block(Hit after,int count){
    return query("select distinct e.relationship_id,e.source_object_id,e.relation_iri,e.target_object_id,"
        +"o.canonical_type,array_position(cast(:types as text[]),o.canonical_type) as rank", """
        and (array_position(cast(:types as text[]),o.canonical_type),e.%1$s,e.relationship_id)>(:rank,:object,:edge)
        order by rank,e.%1$s,e.relationship_id limit :lim
        """.formatted(opposite))
        .param("rank",after==null?0:plan.targetTypes().indexOf(after.canonicalType())+1)
        .param("object",after==null?null:after.urbanObjectId(),Types.OTHER)
        .param("edge",after==null?null:after.relationshipId(),Types.OTHER)
        .param("lim",count).query().listOfRows();
  }

  private JdbcClient.StatementSpec query(String columns,String tail){
    return lots.db.sql("""
        %s from (%s) e
        join ouf_udp.lot_object o on o.urban_object_id=e.%s
        join ouf_udp.lot_current live on live.visible_hash=o.visible_hash and live.tenant_id=:tenant
        left join ouf_udp.publication_visibility_current pv on pv.partition_id=live.partition_id
        %s
        and e.%s=:id and e.relation_iri=:iri and o.canonical_type=any(:types)
        and not ouf_udp.hidden(o.visible_hash,o.urban_object_id)
        %s
        """.formatted(columns,EDGE_SOURCES.formatted(anchor),opposite,VISIBLE_EDGES.formatted(opposite),anchor,tail))
        .param("h",origin.get("visible_hash")).param("tenant",auth.tenantId()).param("id",plan.anchorObjectId())
        .param("iri",plan.relationIri()).param("types",plan.targetTypes().toArray(String[]::new));
  }
}
