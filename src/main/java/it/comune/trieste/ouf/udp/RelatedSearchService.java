package it.comune.trieste.ouf.udp;

import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class RelatedSearchService {
  private static final int MAX_TARGET_TYPES = 10;
  private static final int MAX_RESULTS = 200;
  private final JdbcClient db;
  private final QueryBudgetStore budgets;

  public RelatedSearchService(JdbcClient db, QueryBudgetStore budgets) {
    this.db = db;
    this.budgets = budgets;
  }

  @org.springframework.beans.factory.annotation.Autowired private ServingSnapshot snapshots;
  private PageCursor cursors=PageCursor.LOCAL;
  @org.springframework.beans.factory.annotation.Value(PageCursor.CONFIG)
  private void cursorKey(String key){cursors=PageCursor.configured(key);}
  public Result search(Request request,ServingAuthorizationContext auth){
    return search(request,auth,null);
  }

  public Result search(Request request,ServingAuthorizationContext auth,String cursor){
    return ServingSnapshot.read(snapshots,auth,false,()->page(request,auth,cursor));
  }

  private Result page(Request request,ServingAuthorizationContext auth,String cursor){
    auth.require("urban.object.related_search");
    LogicalQueryPlan plan = translate(request);
    var lot=lots==null?Optional.<Map<String,Object>>empty():lots.linkAnchor(plan.anchorObjectId(),auth);
    if(lot.isEmpty())ensureVisibleAnchor(plan, auth);
    else if(!plan.anchorType().equals(lot.get().get("canonical_type")) || !lots.readableAnchor(lot.get(),auth))
      throw new ResponseStatusException(HttpStatus.NOT_FOUND,"UDP_RELATED_SEARCH_ANCHOR_NOT_VISIBLE");
    budgets.consume(auth, "GRAPH", 1, plan.maxResults(), plan.maxResults(),
        plan.maxResults() * 192L, 2000);
    db.sql("set local statement_timeout='2000ms'").update();

    if(lot.isPresent()){
      boolean inbound=plan.direction()==Direction.INBOUND;
      var row=lot.get();
      String binding=PageCursor.scope(auth,"lot-related-v3",plan,row.get("visible_hash"),row.get("_visibility"),
          row.get("_model"),new TreeSet<>(auth.allowedDataLabels()),new TreeSet<>(auth.capabilities()),
          auth.checkPolicy() instanceof ReadPolicy policy?policy.version():null);
      // Old ID-only positions have no evidence for the opposite list and cannot be upgraded safely.
      var data=cursor==null?null:cursors.open(binding,cursor,36+32);
      Hit after=data==null?null:position(plan,data);
      if(auth.allowedDataLabels().isEmpty())return new Result(List.of(),false,plan);
      var page=lots.links(row,inbound,after,plan.maxResults(),auth,plan);
      var digest=HexFormat.of().parseHex(LotContract.hash(page.projection()).substring("sha256:".length()));
      if(data!=null && !data.equals(java.nio.ByteBuffer.wrap(digest)))throw new PageCursor.Invalid();
      var hits=page.matches().stream().map(e->new Hit(e.id(),e.other(inbound),e.type())).toList();
      String next=page.more()?token(plan,binding,page.next(inbound),digest):null;
      return new Result(hits,page.more() && !page.partial(),plan,next!=null,next);
    }
    String scope=PageCursor.scope(auth,"related",plan);
    Hit after=seek(plan,scope,cursor);
    if(auth.allowedDataLabels().isEmpty())return new Result(List.of(),false,plan);
    var page=AuthorizedPage.<Hit,Hit>permitted(plan.maxResults(),after,(key,count)->block(plan,auth,key,count),hit->hit,rows->{
      var allowed=new OwnerQueryGuard(db).edges("urban.object.related_search",rows.stream().map(Hit::relationshipId).toList(),auth);
      return hit->Boolean.TRUE.equals(allowed.get(hit.relationshipId()));
    });
    String next=page.next()==null?null:token(plan,scope,page.next(),new byte[0]);
    return new Result(page.items(),page.more(),plan,next!=null,next);
  }

  @org.springframework.beans.factory.annotation.Autowired(required=false) LotServing lots;

  public com.fasterxml.jackson.databind.JsonNode csvCount(com.fasterxml.jackson.databind.JsonNode selector,ServingAuthorizationContext auth){
    auth.require("urban.object.related_search");
    if(lots==null || !lots.linksChoice || !"HUMAN".equals(auth.principalType()))
      throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    return ServingSnapshot.committed(snapshots,()->{
      budgets.consume(auth,"GRAPH",1,0,0,64,2000);
      db.sql("set local statement_timeout='2000ms'").update();
      var answer=lots.relatedCount(selector,auth);
      auth.fresh();
      return answer;
    });
  }

  LogicalQueryPlan translate(Request request) {
    if (request == null || request.anchorObjectId() == null
        || invalidIri(request.anchorType()) || invalidIri(request.relationIri())
        || request.direction() == null || request.targetTypes() == null
        || request.targetTypes().isEmpty() || request.targetTypes().size() > MAX_TARGET_TYPES
        || request.targetTypes().stream().anyMatch(RelatedSearchService::invalidIri)
        || request.maxResults() < 1 || request.maxResults() > MAX_RESULTS) {
      throw new IllegalArgumentException("UDP_RELATED_SEARCH_INPUT_INVALID");
    }
    List<String> targetTypes = request.targetTypes().stream().distinct().sorted().toList();
    return new LogicalQueryPlan(request.anchorObjectId(), request.anchorType(),
        request.relationIri(), request.direction(), targetTypes, request.maxResults(),
        "FIXED_RELATIONSHIP_JOIN");
  }

  private void ensureVisibleAnchor(LogicalQueryPlan plan, ServingAuthorizationContext auth) {
    long visible = db.sql("select count(*) from ouf_udp.urban_object_record where urban_object_id=:id and canonical_type=:type and tenant_id=:tenant and status='ACTIVE'")
        .param("id", plan.anchorObjectId()).param("type", plan.anchorType())
        .param("tenant", auth.tenantId()).query(Long.class).single();
    if (visible == 0 || !new OwnerQueryGuard(db).object(plan.anchorObjectId(),auth,plan.anchorType())) {
      throw new ResponseStatusException(HttpStatus.NOT_FOUND, "UDP_RELATED_SEARCH_ANCHOR_NOT_VISIBLE");
    }
  }

  private Hit seek(LogicalQueryPlan plan,String scope,String cursor){
    if(cursor==null)return null;
    return position(plan,cursors.open(scope,cursor,36));
  }
  private Hit position(LogicalQueryPlan plan,java.nio.ByteBuffer data){
    return new Hit(PageCursor.take(data),PageCursor.take(data),plan.targetTypes().get(data.getInt()));
  }
  private String token(LogicalQueryPlan plan,String scope,Hit hit,byte[] projection){
    var data=PageCursor.put(java.nio.ByteBuffer.allocate(36+projection.length),hit.relationshipId());
    PageCursor.put(data,hit.urbanObjectId()).putInt(plan.targetTypes().indexOf(hit.canonicalType())).put(projection);
    return cursors.seal(scope,data);
  }
  private List<Hit> block(LogicalQueryPlan plan,ServingAuthorizationContext auth,Hit after,int count){
    boolean inbound=plan.direction()==Direction.INBOUND;
    return db.sql("""
        select r.relationship_id,o.urban_object_id object_id,o.canonical_type
        from ouf_udp.urban_relationship r
        join ouf_udp.relationship_revision v on v.relationship_revision_id=r.current_revision_id
        join ouf_udp.urban_object_record o on o.urban_object_id=r.%s_object_id
        where r.%s_object_id=:anchor and r.relation_iri=:relation and r.status='ACTIVE' and o.status='ACTIVE'
          and o.tenant_id=:tenant and o.canonical_type in (:types) and v.access_label in (:labels)
          and (cast(:kind as text) is null or (o.canonical_type,o.urban_object_id,r.relationship_id)>(:kind,:object,:edge))
        order by o.canonical_type,o.urban_object_id,r.relationship_id limit :limit
        """.formatted(inbound?"source":"target",inbound?"target":"source"))
        .param("anchor",plan.anchorObjectId()).param("relation",plan.relationIri())
        .param("tenant",auth.tenantId()).param("types",plan.targetTypes())
        .param("labels",auth.allowedDataLabels()).param("limit",count)
        .param("kind",after==null?null:after.canonicalType(),java.sql.Types.VARCHAR)
        .param("object",after==null?null:after.urbanObjectId(),java.sql.Types.OTHER)
        .param("edge",after==null?null:after.relationshipId(),java.sql.Types.OTHER)
        .query((rs,row)->new Hit(rs.getObject("relationship_id",UUID.class),
            rs.getObject("object_id",UUID.class),rs.getString("canonical_type"))).list();
  }

  private static boolean invalidIri(String value) {
    return value == null || value.isBlank() || value.length() > 256 || value.contains("*")
        || value.chars().anyMatch(Character::isWhitespace);
  }

  public enum Direction { INBOUND, OUTBOUND }
  public record Request(UUID anchorObjectId, String anchorType, String relationIri,
                        Direction direction, List<String> targetTypes, int maxResults) {}
  public record LogicalQueryPlan(UUID anchorObjectId, String anchorType, String relationIri,
                                 Direction direction, List<String> targetTypes, int maxResults,
                                 String physicalStrategy) {
    public LogicalQueryPlan { targetTypes = List.copyOf(targetTypes); }
  }
  public record Hit(UUID relationshipId, UUID urbanObjectId, String canonicalType) {}
  public record Result(List<Hit> hits, boolean truncated, LogicalQueryPlan plan,boolean partial,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL) String nextCursor) {
    public Result(List<Hit> hits,boolean truncated,LogicalQueryPlan plan,boolean partial){this(hits,truncated,plan,partial,null);}
    public Result(List<Hit> hits,boolean truncated,LogicalQueryPlan plan){this(hits,truncated,plan,false);}
    public Result { hits = List.copyOf(hits); }
  }
}
