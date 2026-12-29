package it.comune.trieste.ouf.udp;

import java.sql.Types;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class GraphQueryService {
  private final JdbcClient db;private final QueryBudgetStore budgets;private final CapabilityRouter router;public GraphQueryService(JdbcClient db,QueryBudgetStore budgets,CapabilityRouter router){this.db=db;this.budgets=budgets;this.router=router;}
  @org.springframework.beans.factory.annotation.Autowired private ServingSnapshot snapshots;
  private PageCursor cursors=PageCursor.LOCAL;
  @org.springframework.beans.factory.annotation.Value(PageCursor.CONFIG)
  private void cursorKey(String key){cursors=PageCursor.configured(key);}

  public GraphResult neighbors(UUID start,List<String> relations,int nodes,int edges,ServingAuthorizationContext auth){
    return neighbors(start,relations,nodes,edges,auth,null);
  }
  public GraphResult neighbors(UUID start,List<String> relations,int nodes,int edges,ServingAuthorizationContext auth,String cursor){
    return ServingSnapshot.read(snapshots,auth,false,()->{
      auth.require("urban.graph.neighbors");
      ensureVisible(start,auth);
      validate(relations,nodes,edges,200,500);
      String scope=PageCursor.scope(auth,"neighbors",start,relations,nodes,edges);
      UUID after=cursors.uuid(scope,cursor);
      budgets.consume(auth,"GRAPH",1,nodes,edges,estimateBytes(nodes,edges),2000);
      timeout();
      var page=AuthorizedPage.<Edge,UUID>permitted(edges,after,
          (seek,count)->queryOneHop(start,relations,count,seek,auth),Edge::relationshipId,block->{
            var allowed=new OwnerQueryGuard(db).edges("urban.graph.neighbors",block.stream().map(Edge::relationshipId).toList(),auth);
            return edge->Boolean.TRUE.equals(allowed.get(edge.relationshipId()));
          });
      return result(start,nodes,page,"INDEXED_ADJACENCY",page.partial()?cursors.encode(scope,page.next()):null);
    });
  }

  private record Path(Edge edge,List<UUID> via){}
  public GraphResult traverse(UUID start,List<String> relations,int depth,int nodes,int edges,
                              CapabilityRouter.TraversalPurpose purpose,ServingAuthorizationContext auth){
    return traverse(start,relations,depth,nodes,edges,purpose,auth,null);
  }
  public GraphResult traverse(UUID start,List<String> relations,int depth,int nodes,int edges,
                              CapabilityRouter.TraversalPurpose purpose,ServingAuthorizationContext auth,String cursor){
    return ServingSnapshot.read(snapshots,auth,false,()->{
      router.authorizeTraverse(new CapabilityRouter.TraversalIntent(start,relations,purpose),auth);
      if(depth<1||depth>4)throw new IllegalArgumentException("UDP_GRAPH_DEPTH_OUT_OF_RANGE");
      validate(relations,nodes,edges,500,1000);
      ensureVisible(start,auth);
      String scope=PageCursor.scope(auth,"traverse",start,relations,depth,nodes,edges,purpose);
      var after=pathKey(scope,cursor);
      budgets.consume(auth,"GRAPH",1,nodes,edges,estimateBytes(nodes,edges),2000);
      timeout();
      if(auth.allowedDataLabels().isEmpty())return new GraphResult(List.of(start),List.of(),false,"BOUNDED_RECURSIVE_CTE");
      // Authorize the complete path, even if its parent is outside this block.
      var page=AuthorizedPage.<Path,List<UUID>>permitted(edges,after,(seek,count)->db.sql("""
          with recursive walk(source_id,relation_iri,target_id,relationship_id,depth,path,via) as (
            select r.source_object_id,r.relation_iri,r.target_object_id,r.relationship_id,1,
              array[r.source_object_id,r.target_object_id],array[r.relationship_id]
            from ouf_udp.urban_relationship r join ouf_udp.relationship_revision v on v.relationship_revision_id=r.current_revision_id
            join ouf_udp.urban_object_record t on t.urban_object_id=r.target_object_id
            where r.source_object_id=:s and r.status='ACTIVE' and r.relation_iri in (:relations)
              and v.access_label in (:labels) and t.tenant_id=:tenant
            union all
            select r.source_object_id,r.relation_iri,r.target_object_id,r.relationship_id,w.depth+1,
              w.path||r.target_object_id,w.via||r.relationship_id
            from walk w join ouf_udp.urban_relationship r on r.source_object_id=w.target_id
            join ouf_udp.relationship_revision v on v.relationship_revision_id=r.current_revision_id
            join ouf_udp.urban_object_record t on t.urban_object_id=r.target_object_id
            where w.depth<:depth and r.status='ACTIVE' and r.relation_iri in (:relations)
              and v.access_label in (:labels) and t.tenant_id=:tenant and not r.target_object_id=any(w.path))
          select source_id,relation_iri,target_id,relationship_id,depth,via from walk
          where :level=0 or (depth,relationship_id,via)>(:level,:edge,cast(:via as uuid[]))
          order by depth,relationship_id,via limit :limit
          """).param("s",start).param("relations",relations).param("labels",auth.allowedDataLabels())
          .param("tenant",auth.tenantId()).param("depth",depth).param("limit",count)
          .param("level",seek==null?0:seek.size()).param("edge",seek==null?null:seek.getLast(),Types.OTHER)
          .param("via",seek==null?new UUID[0]:seek.toArray(UUID[]::new))
          .query((rs,i)->new Path(new Edge(rs.getObject(4,UUID.class),rs.getObject(1,UUID.class),
              rs.getString(2),rs.getObject(3,UUID.class),rs.getInt(5)),Arrays.asList((UUID[])rs.getArray(6).getArray()))).list(),
          Path::via,block->{
            var allowed=new OwnerQueryGuard(db).edges("urban.graph.traverse",block.stream().flatMap(p->p.via.stream()).distinct().toList(),auth);
            return path->path.via.stream().allMatch(id->Boolean.TRUE.equals(allowed.get(id)));
          });
      return result(start,nodes,new AuthorizedPage<>(page.items().stream().map(Path::edge).toList(),page.next(),page.partial()),
          "BOUNDED_RECURSIVE_CTE",page.partial()?pathToken(scope,page.next()):null);
    });
  }

  // Depth and last relationship are determined by the complete path, including ties.
  private String pathToken(String scope,List<UUID> via){
    var data=java.nio.ByteBuffer.allocate(4+4*16).putInt(via.size());
    via.forEach(id->PageCursor.put(data,id));
    return cursors.seal(scope,data);
  }
  private List<UUID> pathKey(String scope,String token){
    if(token==null)return null;
    var data=cursors.open(scope,token,4+4*16);
    int depth=data.getInt();
    if(depth<1 || depth>4)throw new PageCursor.Invalid();
    var via=new ArrayList<UUID>();
    for(int i=0;i<depth;i++)via.add(PageCursor.take(data));
    return via;
  }
  private GraphResult result(UUID start,int maxNodes,AuthorizedPage<Edge,?> page,String plan,String continuation){
    Set<UUID> nodes=new LinkedHashSet<>();
    nodes.add(start);
    for(var edge:page.items()){
      nodes.add(edge.source());
      nodes.add(edge.target());
      if(nodes.size()>maxNodes)throw new IllegalArgumentException("UDP_GRAPH_NODE_LIMIT");
    }
    return new GraphResult(List.copyOf(nodes),page.items(),page.more(),plan,page.partial(),
        continuation);
  }
  private void ensureVisible(UUID start,ServingAuthorizationContext auth){long visible=db.sql("select count(*) from ouf_udp.urban_object_record where urban_object_id=:id and tenant_id=:tenant").param("id",start).param("tenant",auth.tenantId()).query(Long.class).single();if(visible==0)throw new ResponseStatusException(HttpStatus.NOT_FOUND,"UDP_OBJECT_NOT_VISIBLE");new OwnerQueryGuard(db).requireObject(start,auth);}
  private List<Edge> queryOneHop(UUID start,List<String> relations,int max,UUID after,ServingAuthorizationContext auth){if(auth.allowedDataLabels().isEmpty())return List.of();return db.sql("select r.relationship_id,r.source_object_id,r.relation_iri,r.target_object_id from ouf_udp.urban_relationship r join ouf_udp.relationship_revision v on v.relationship_revision_id=r.current_revision_id join ouf_udp.urban_object_record t on t.urban_object_id=r.target_object_id where r.source_object_id=:s and r.status='ACTIVE' and r.relation_iri in (:r) and v.access_label in (:l) and t.tenant_id=:t and (cast(:after as uuid) is null or r.relationship_id>:after) order by r.relationship_id limit :m").param("after",after,Types.OTHER).param("s",start).param("r",relations).param("l",auth.allowedDataLabels()).param("t",auth.tenantId()).param("m",max).query((rs,n)->new Edge(rs.getObject("relationship_id",UUID.class),rs.getObject("source_object_id",UUID.class),rs.getString("relation_iri"),rs.getObject("target_object_id",UUID.class),1)).list();}
  private void timeout(){db.sql("set local statement_timeout='2000ms'").update();}
  private static void validate(List<String> relations,int nodes,int edges,int maxNodes,int maxEdges){if(relations==null||relations.isEmpty()||relations.size()>20||relations.stream().anyMatch(x->x==null||x.isBlank()||x.contains("*")))throw new IllegalArgumentException("UDP_GRAPH_RELATION_ALLOWLIST_REQUIRED");if(nodes<1||nodes>maxNodes||edges<1||edges>maxEdges)throw new IllegalArgumentException("UDP_GRAPH_LIMIT_OUT_OF_RANGE");}
  private static long estimateBytes(int nodes,int edges){return nodes*128L+edges*256L;}
  public record Edge(UUID relationshipId,UUID source,String relationIri,UUID target,int depth){}
  public record GraphResult(List<UUID> nodes,List<Edge> edges,boolean truncated,String physicalPlan,boolean partial,
                            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL) String nextCursor){
    public GraphResult(List<UUID> nodes,List<Edge> edges,boolean truncated,String physicalPlan){this(nodes,edges,truncated,physicalPlan,false,null);}public GraphResult{nodes=List.copyOf(nodes);edges=List.copyOf(edges);}}
}
