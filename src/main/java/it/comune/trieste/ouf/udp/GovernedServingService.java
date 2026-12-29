package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class GovernedServingService {
  @org.springframework.beans.factory.annotation.Autowired private ServingSnapshot snapshots;
  private PageCursor cursors=PageCursor.LOCAL;
  @org.springframework.beans.factory.annotation.Value(PageCursor.CONFIG)
  private void cursorKey(String key){cursors=PageCursor.configured(key);}
  @org.springframework.beans.factory.annotation.Autowired(required=false) private LotServing lots;
  @org.springframework.beans.factory.annotation.Autowired(required=false) ConceptLabels concepts;
  private final JdbcClient db;private final ObjectMapper json;private final AcquisitionEvidenceService acquisition;public GovernedServingService(JdbcClient db,ObjectMapper json,AcquisitionEvidenceService acquisition){this.db=db;this.json=json;this.acquisition=acquisition;}

  public Map<String,Object> current(UUID id,ServingAuthorizationContext auth){
    return ServingSnapshot.read(snapshots,auth,false,()->currentObject(id,auth));
  }
  private Map<String,Object> currentObject(UUID id,ServingAuthorizationContext auth){auth.require("urban.object.read");
    if(lots!=null){
      var row=lots.current(id,auth);
      if(row.isPresent()){
        var item=lots.project(row.get(),"urban.object.read",auth);
        if(item==null){
          if(LotServing.classified(row.get()))throw LotServing.invisible();
          throw new ResponseStatusException(HttpStatus.FORBIDDEN,"UDP_RESOURCE_NOT_AUTHORIZED");
        }
        return item;
      }
    }
    Map<String,Object> object=object(id,auth);auth.requireResource("urban.object.read","object",id,"OPEN",Map.of("canonicalType",String.valueOf(object.get("canonical_type"))));UUID revision=(UUID)object.get("current_revision_id");Map<String,Object> out=identity(object);if(revision!=null){out.put("revisionId",revision);if(Boolean.TRUE.equals(object.get("api_retired")))return out;properties(List.of(new Projection(out,id,revision)),"urban.object.read",auth);geometry(id,out,auth);}return out;}
  public Page<Map<String,Object>> history(UUID id,int requested,String cursor,OffsetDateTime asOf,ServingAuthorizationContext auth){
    return ServingSnapshot.read(snapshots,auth,false,()->historyPage(id,requested,cursor,asOf,auth));
  }
  private Page<Map<String,Object>> historyPage(UUID id,int requested,String cursor,OffsetDateTime asOf,ServingAuthorizationContext auth){
    auth.require("urban.object.history.read");
    int size=size(requested,100);
    String scope=PageCursor.scope(auth,"history",id,String.valueOf(asOf));
    long before=cursors.before(scope,cursor);
    if(lots!=null){
      var current=lots.current(id,auth);
      if(current.isPresent())return lots.history(current.get(),before,asOf,size,auth);
    }
    object(id,auth);
    auth.requireResource("urban.object.history.read","object",id,"OPEN",Map.of());
    var page=AuthorizedPage.<Map<String,Object>,Long,Map<String,Object>>scan(size,before,100,(seek,count)->db.sql("""
        select r.revision_id,r.revision_no,r.recorded_at,r.valid_from,r.valid_to,
          h.source_id as _policy_source,h.ingestion_run_id as _policy_job,
          (select a.object_status from ouf_udp.api_handoff_outcome a where a.handoff_id=r.source_handoff_id) status
        from ouf_udp.object_revision r left join ouf_udp.handoff_intake h on h.handoff_id=r.source_handoff_id
        where r.urban_object_id=:u and r.revision_no<:b
          and (cast(:a as timestamptz) is null or r.recorded_at<=cast(:a as timestamptz))
        order by r.revision_no desc limit :l
        """).param("u",id).param("b",seek).param("a",asOf,Types.TIMESTAMP_WITH_TIMEZONE)
        .param("l",count).query().listOfRows(),row->((Number)row.get("revision_no")).longValue(),row->{
      if(!auth.permits("urban.object.history.read","object",id,"OPEN",
          dataScope(row,Map.of("revisionRef",row.get("revision_id").toString()))))return null;
      var item=new LinkedHashMap<>(row);
      item.keySet().removeAll(Set.of("_policy_source","_policy_job"));
      if(item.get("status")==null)item.remove("status");
      return item;
    });
    properties(page.items().stream().map(item->new Projection(item,id,(UUID)item.get("revision_id"))).toList(),
        "urban.object.history.read",auth);
    return new Page<>(page.items(),page.next()==null?null:cursors.encode(scope,page.next()),page.partial());
  }
  public SearchPage search(String type,int requested,String cursor,ServingAuthorizationContext auth){
    return search(type,requested,cursor,null,auth);
  }

  public SearchPage search(String type,int requested,String cursor,String publicationRef,ServingAuthorizationContext auth){
    return ServingSnapshot.read(snapshots,auth,false,()->searchPage(type,requested,cursor,publicationRef,auth,true));
  }

  public SearchPage chatSearch(String type,int requested,String cursor,String publicationRef,ServingAuthorizationContext auth){
    return ServingSnapshot.read(snapshots,auth,false,()->searchPage(type,requested,cursor,publicationRef,auth,false));
  }

  // READ COMMITTED permits a final freshness check after policy evaluation.
  @Transactional(isolation=Isolation.READ_COMMITTED,readOnly=true,timeout=10)
  public LotServing.CsvReceipt csvReceipt(com.fasterxml.jackson.databind.JsonNode selector,ServingAuthorizationContext auth){
    auth.require("urban.object.search");
    if(lots==null || !"HUMAN".equals(auth.principalType()))throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    return lots.csvReceipt(selector,auth);
  }

  @Transactional(isolation=Isolation.READ_COMMITTED,readOnly=true,timeout=10)
  public LotServing.PublishedPage published(com.fasterxml.jackson.databind.JsonNode selector,ServingAuthorizationContext auth){
    auth.require("urban.object.search");
    if(lots==null || !"HUMAN".equals(auth.principalType()))throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    return lots.published(selector,auth);
  }

  @Transactional(isolation=Isolation.READ_COMMITTED,readOnly=true,timeout=10)
  public com.fasterxml.jackson.databind.JsonNode publishedV2(com.fasterxml.jackson.databind.JsonNode selector,ServingAuthorizationContext auth){
    if(lots==null)throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    return lots.publishedV2(selector,auth);
  }

  private SearchPage searchPage(String type,int requested,String cursor,String publicationRef,
                                ServingAuthorizationContext auth,boolean includeLots){
    String capability="urban.object.search";
    auth.require(capability);
    if(type==null||type.isBlank()||type.contains("%")||type.contains("*"))
      throw new IllegalArgumentException("UDP_INDEXED_TYPE_FILTER_REQUIRED");
    int size=size(requested,100);
    String scope=PageCursor.scope(auth,includeLots?"objects":"chat",type,publicationRef);
    UUID after=cursors.uuid(scope,cursor);
    // Only current support from this publication qualifies, even when the object has other active sources.
    String publicationJoin=publicationRef==null?"":"""
        join lateral (
          select s.source_id as _policy_source,h.ingestion_run_id as _policy_job
          from ouf_udp.api_source_object s
          join ouf_udp.handoff_intake h on h.handoff_id=s.current_handoff
          where s.urban_object_id=o.urban_object_id and s.tenant_id=o.tenant_id and s.state='ACTIVE'
            and h.payload_json #>> '{contractRefs,bundleRef}' = :publication
          order by s.source_id,s.type_code,s.source_object_id limit 1
        ) support on true
        """;
    String columns=publicationRef==null?"":", support._policy_source, support._policy_job";
    String sql="""
        select o.urban_object_id,o.canonical_type,o.status,o.current_revision_id,o.revision%s
        from ouf_udp.urban_object_record o
        %s
        where o.tenant_id=:t and o.canonical_type=:c and o.status='ACTIVE'
          and (cast(:a as uuid) is null or o.urban_object_id>cast(:a as uuid))
        order by o.urban_object_id limit :l
        """.formatted(columns,publicationJoin);
    long start=System.nanoTime();
    var scan=AuthorizedPage.<Map<String,Object>,UUID,Projection>scan(size,after,
        size+1,1000,(seek,count)->{
      var query=db.sql(sql).param("t",auth.tenantId()).param("c",type).param("a",seek,Types.OTHER).param("l",count);
      if(publicationRef!=null)query=query.param("publication",publicationRef);
      List<Map<String,Object>> rows=query.query().listOfRows();
      if(lots!=null && includeLots){
        rows=new ArrayList<>(rows);
        rows.addAll(lots.search(type,seek,count,publicationRef,auth));
        rows.sort(Comparator.comparing(row->row.get("urban_object_id").toString()));
      }
      return rows;
    },row->(UUID)row.get("urban_object_id"),block->row->{
      var item=visible(row,type,capability,auth);
      if(item==null)return null;
      UUID revision=row.containsKey("lot_body")?null:(UUID)row.get("current_revision_id");
      return new Projection(item,(UUID)row.get("urban_object_id"),revision);
    },()->System.nanoTime()-start>=searchMs*1_000_000);
    properties(scan.items().stream().filter(p->p.revision!=null).toList(),capability,auth);
    var items=scan.items().stream().map(Projection::item).toList();
    boolean redacted=scan.partial();
    String nextCursor=scan.next()==null?null:cursors.encode(scope,scan.next());
    boolean empty=cursor==null&&items.isEmpty();
    Integer pollAfter=publicationRef==null&&empty&&!redacted?acquisition.pollAfterSeconds(type,null,auth):null;
    // A visible result proves the reference through its current publication support.
    String verifiedPublicationRef=items.isEmpty()?null:publicationRef;
    var page=new SearchPage(items,nextCursor,redacted,SearchOutcome.forPage(nextCursor!=null,redacted,pollAfter,empty),pollAfter,verifiedPublicationRef);
    var result=concepts==null?page:bounded(page,scope);
    return result;
  }

  /** How long a page goes on looking past the objects its reader cannot see. */
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.search-scan-ms:5000}") long searchMs=5_000;

  private Map<String,Object> visible(Map<String,Object> row,String type,String capability,ServingAuthorizationContext auth){
    if(row.containsKey("_unreadable"))return null;
    if(!row.containsKey("lot_body"))
      return auth.permits(capability,"object",row.get("urban_object_id"),"OPEN",dataScope(row,Map.of("canonicalType",type)))?identity(row):null;
    // The columns first, without the database: a whole source may be unreadable to this person.
    var body=LotServing.stored((String)row.get("lot_body"));
    return body.has("columnAccess") && !lots.visible(row,body,auth,capability)?null:lots.project(row,capability,auth);
  }

  private static final int PAGE_BYTES=3*1024*1024;

  private int bytes(Object value){
    try{return json.writeValueAsBytes(value).length;}
    catch(com.fasterxml.jackson.core.JsonProcessingException e){throw new IllegalStateException(e);}
  }

  private SearchPage bounded(SearchPage page,String scope){
    var items=page.items();
    if(items.isEmpty())return page;
    long total=0;
    int fits=0;
    for(int i=0;i<items.size();i++){
      total+=bytes(items.get(i))+(i==0?0:1);
      if(total>PAGE_BYTES)break;
      if(i==items.size()-1 && bytes(page)<=PAGE_BYTES)return page;
      String cursor=cursors.encode(scope,(UUID)items.get(i).get("urbanObjectId"));
      var envelope=new SearchPage(List.of(),cursor,false,SearchOutcome.PARTIAL,null,page.publicationRef());
      if(total+bytes(envelope)<=PAGE_BYTES)fits=i+1;
    }
    if(fits==0)throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE,"UDP_PAGE_TOO_LARGE");
    return new SearchPage(items.subList(0,fits),cursors.encode(scope,(UUID)items.get(fits-1).get("urbanObjectId")),
        false,SearchOutcome.PARTIAL,null,page.publicationRef());
  }
  public Page<Map<String,Object>> relationships(UUID id,int requested,String cursor,ServingAuthorizationContext auth){return relationships(id,requested,cursor,"OUTBOUND",auth);}
  public Page<Map<String,Object>> relationships(UUID id,int requested,String cursor,String direction,ServingAuthorizationContext auth){
    return ServingSnapshot.read(snapshots,auth,false,()->relationshipPage(id,requested,cursor,direction,auth));
  }
  private Page<Map<String,Object>> relationshipPage(UUID id,int requested,String cursor,String direction,ServingAuthorizationContext auth){
    if(!Set.of("OUTBOUND","INBOUND").contains(direction))throw new IllegalArgumentException("UDP_RELATION_DIRECTION_INVALID");boolean inbound="INBOUND".equals(direction);
    String endpoint=inbound?"r.source_object_id":"r.target_object_id",anchor=inbound?"r.target_object_id":"r.source_object_id";
    auth.require("urban.relationship.read");
    int size=size(requested,100);
    String scope=PageCursor.scope(auth,"relationships",id,inbound);
    UUID after=cursors.uuid(scope,cursor);
    if(lots!=null){
      var current=lots.linkAnchor(id,auth);
      if(current.isPresent())return lots.relationships(current.get(),inbound,after,size,auth);
    }
    var origin=object(id,auth);
    if(!auth.permits("urban.object.read","object",id,"OPEN",
        Map.of("canonicalType",String.valueOf(origin.get("canonical_type")))))throw LotServing.invisible();
    if(Boolean.TRUE.equals(origin.get("api_retired")) || auth.allowedDataLabels().isEmpty())return new Page<>(List.of(),null);
    var audit=new ServingRedactions();
    var page=AuthorizedPage.<Map<String,Object>,UUID,Map<String,Object>>scan(size,after,100,(seek,count)->
        db.sql("select target.canonical_type as _opposite_type,r.relationship_id,r.source_object_id,r.relation_iri,r.target_object_id,v.access_label,h.source_id as _policy_source,h.ingestion_run_id as _policy_job from ouf_udp.urban_relationship r join ouf_udp.relationship_revision v on v.relationship_revision_id=r.current_revision_id join ouf_udp.relationship_contribution rc on rc.contribution_id=v.contribution_id join ouf_udp.handoff_intake h on h.handoff_id=rc.handoff_id join ouf_udp.urban_object_record target on target.urban_object_id="+endpoint+" where "+anchor+"=:u and r.status='ACTIVE' and target.tenant_id=:t and target.status='ACTIVE' and v.access_label in (:labels) and (cast(:a as uuid) is null or r.relationship_id>cast(:a as uuid)) order by r.relationship_id limit :l").param("u",id).param("t",auth.tenantId()).param("labels",auth.allowedDataLabels()).param("a",seek,Types.OTHER).param("l",count).query().listOfRows(),
        row->(UUID)row.get("relationship_id"),row->{
      Object opposite=row.get(inbound?"source_object_id":"target_object_id");
      if(!auth.permits("urban.object.read","object",opposite,"OPEN",
          Map.of("canonicalType",String.valueOf(row.get("_opposite_type"))))){
        audit.add("object://"+opposite,"OPEN");
        return null;
      }
      if(!auth.permits("urban.relationship.read","relationship",row.get("relationship_id"),String.valueOf(row.get("access_label")),
          dataScope(row,Map.of("sourceObjectRef",row.get("source_object_id").toString(),
              "targetObjectRef",row.get("target_object_id").toString(),"relationIri",String.valueOf(row.get("relation_iri"))))))return null;
      var projection=new LinkedHashMap<>(row);
      projection.keySet().removeAll(Set.of("_policy_source","_policy_job","_opposite_type"));
      return projection;
    });
    audit.write(db,auth,"urban.object.read");
    String next=page.next()==null?null:cursors.encode(scope,page.next());
    return new Page<>(page.items(),next,page.partial());
  }
  /** Internal owner diagnostics. No public raw-proof route. */
  public List<LotReferenceReader.Finding> referenceState(UUID id,ServingAuthorizationContext auth){
    return ServingSnapshot.read(snapshots,auth,true,()->inspect(id,auth));
  }
  private List<LotReferenceReader.Finding> inspect(UUID id,ServingAuthorizationContext auth){
    for(String cap:List.of("resolution.issue.read","urban.relationship.read","urban.object.read","lineage.raw.read"))auth.require(cap);
    if(lots==null || !lots.references)throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,"UDP_LOT_REFERENCES_DISABLED");
    var origin=lots.linkAnchor(id,auth).filter(row->lots.readableAnchor(row,auth)).orElseThrow(LotServing::invisible);
    if(!auth.permits("resolution.issue.read","object",id,"RESTRICTED",
        Map.of("canonicalType",origin.get("canonical_type").toString())))throw LotServing.invisible();
    return new LotReferenceReader(lots,auth,"urban.relationship.read").inspect(origin);
  }

  record Lineage(List<Map<String,Object>> items,boolean truncated,String continuation){
    Lineage(List<Map<String,Object>> items,boolean truncated){this(items,truncated,null);}
  }

  public List<Map<String,Object>> lineage(UUID id,String property,ServingAuthorizationContext auth){
    return lineageResult(id,property,auth).items();
  }

  public Lineage lineageResult(UUID id,String property,ServingAuthorizationContext auth){
    return lineageResult(id,property,auth,null);
  }
  public Lineage lineageResult(UUID id,String property,ServingAuthorizationContext auth,String continuation){
    return ServingSnapshot.read(snapshots,auth,false,()->lineagePage(id,property,auth,continuation));
  }
  private Lineage lineagePage(UUID id,String property,ServingAuthorizationContext auth,String continuation){
    auth.require(property==null?"lineage.object.read":"lineage.property.read");
    if(lots!=null){
      var current=lots.current(id,auth);
      if(current.isPresent())return lots.lineageResult(current.get(),property,auth,continuation);
    }
    object(id,auth);
    if(auth.allowedDataLabels().isEmpty())return new Lineage(List.of(),false);
    String binding=PageCursor.scope(auth,"lineage",id,property);
    int offset=continuation==null?0:Math.toIntExact(cursors.before(binding,continuation));
    if(offset<0){
      if(concepts==null)throw new PageCursor.Invalid();
      return concepts.pending(new ArrayList<>(),id,property,auth,null,iri->true,-offset,cursors,binding);
    }
    var audit=new ServingRedactions();
    var page=AuthorizedPage.<Map<String,Object>>bounded(200,offset,(skip,count)->db.sql("""
        select property_iri,access_label,source_id,provenance_json::text provenance,created_at
        from ouf_udp.property_contribution_record
        where urban_object_id=:u and (cast(:p as text) is null or property_iri=cast(:p as text))
          and access_label in (:labels)
        order by created_at desc,contribution_id limit :count offset :skip
        """).param("u",id).param("p",property,Types.VARCHAR).param("labels",auth.allowedDataLabels())
        .param("count",count).param("skip",skip).query().listOfRows(),block->row->{
      String label=row.get("access_label") instanceof String value?value:null;
      var scope=Map.of("propertyIri",String.valueOf(row.get("property_iri")),"sourceRef",String.valueOf(row.get("source_id")));
      boolean permit=auth.permits(property==null?"lineage.object.read":"lineage.property.read","object",id,label,scope);
      if(!permit)audit.add("lineage://"+id+"/"+row.get("property_iri"),label);
      return permit;
    });
    audit.write(db,auth,property==null?"lineage.object.read":"lineage.property.read");
    boolean truncated=page.more();
    List<Map<String,Object>> out=new ArrayList<>();
    for(var row:page.items()){
      String label=row.get("access_label") instanceof String value?value:null;
      var scope=Map.of("propertyIri",String.valueOf(row.get("property_iri")),"sourceRef",String.valueOf(row.get("source_id")));
      Map<String,Object> provenance=read(String.valueOf(row.get("provenance")));Map<String,Object> item=new LinkedHashMap<>();item.put("propertyIri",row.get("property_iri"));item.put("accessLabel",label);item.put("handoffRef",provenance.get("handoffRef"));item.put("lineageRef",provenance.get("lineageRef"));item.put("contractRefs",provenance.get("contractRefs"));if(auth.permits("lineage.source.read","object",id,label,scope))item.put("sourceIdentity",provenance.get("sourceIdentity"));if(auth.permits("lineage.raw.read","object",id,label,scope))item.put("rawObjectRef",provenance.get("rawObjectRef"));
      if(property!=null){
        var editorial=RowPropertyProvenance.visible(provenance.get(RowPropertyProvenance.KEY),id,scope,auth);
        if(!editorial.isEmpty())item.put(RowPropertyProvenance.KEY,editorial);
      }
      out.add(item);}
    if(!truncated && !page.partial() && concepts!=null && concepts.v2())
      return concepts.pending(out,id,property,auth,null,iri->true,0,cursors,binding);
    return new Lineage(out,truncated,page.partial()?cursors.encode(binding,page.next().longValue()):null);
  }
  private Map<String,Object> object(UUID id,ServingAuthorizationContext auth){return db.sql("select urban_object_id,canonical_type,status,current_revision_id,revision,redirect_to,(status='RETIRED' and exists(select 1 from ouf_udp.api_source_object a where a.urban_object_id=o.urban_object_id and a.state='RETIRED')) api_retired from ouf_udp.urban_object_record o where urban_object_id=:i and tenant_id=:t").param("i",id).param("t",auth.tenantId()).query().listOfRows().stream().findFirst().orElseThrow(()->new ResponseStatusException(HttpStatus.NOT_FOUND,"UDP_OBJECT_NOT_VISIBLE"));}
  private record Projection(Map<String,Object> item,UUID objectId,UUID revision){}
  private void properties(List<Projection> targets,String capability,ServingAuthorizationContext auth){
    if(targets.isEmpty())return;
    var readTime=PropertyEvidence.now(db);
    var values=db.sql("""
        select p.revision_id,p.property_iri,p.datatype,
          case when jsonb_exists(h.payload_json->'codeResolutions',p.property_iri)
            then c.legacy_provenance_json#>>'{contractRefs,bundleRef}' end as bundle_ref,
          (r.authority_state->p.property_iri->>'containsGeometry')::boolean contains_geometry,
          p.value_json::text value,p.access_label,p.reconciliation_evidence::text reconciliation_evidence,
          r.authority_state->p.property_iri->>'status' reconciliation_status,
          (coalesce((h.payload_json#>>'{sourceIdentity,validFrom}')::timestamptz,'-infinity')<=transaction_timestamp()
            and coalesce((h.payload_json#>>'{sourceIdentity,validTo}')::timestamptz,'infinity')>transaction_timestamp()) geometry_current_valid,
          c.source_id as _policy_source,h.ingestion_run_id as _policy_job
        from ouf_udp.property_value p join ouf_udp.object_revision r on r.revision_id=p.revision_id
          join ouf_udp.property_contribution_record c on c.contribution_id=p.contribution_id
          join ouf_udp.handoff_intake h on h.handoff_id=c.handoff_id
        where p.revision_id in (:ids) order by p.revision_id,p.property_iri
        """).param("ids",targets.stream().map(Projection::revision).toList()).query().listOfRows();
    var byRevision=values.stream().collect(java.util.stream.Collectors.groupingBy(row->(UUID)row.get("revision_id")));
    var denied=new ServingRedactions();
    var geometryDenied=new ServingRedactions();
    for(var target:targets){
      var projection=target.item;
      var objectId=target.objectId;
      var revision=target.revision;
      var rows=byRevision.getOrDefault(revision,List.of());
      var out=new LinkedHashMap<String,Object>();
      var datatypes=new LinkedHashMap<String,Object>();
      var labels=new LinkedHashMap<String,Object>();
      for(var row:rows){
        var evidence=row.get("reconciliation_evidence");
        String iri=String.valueOf(row.get("property_iri"));
        if(!"urban.object.history.read".equals(capability)
            && ("NO_VALID_CONTRIBUTION".equals(row.get("reconciliation_status")) || !LinkedPropertyAccess.validAt(evidence,readTime)))continue;
        if(!LinkedPropertyAccess.permits(evidence,objectId,revision,iri,capability,auth))continue;
        String label=(String)row.get("access_label");
        if(!auth.permits(capability,"object",objectId,label,dataScope(row,Map.of("propertyIri",iri,"revisionRef",revision.toString())))){
          denied.add("object://"+objectId+"/property/"+iri,label);
          continue;
        }
        Object value=readAny(String.valueOf(row.get("value")));
        boolean geometry=CanonicalValueType.GEO.equals(row.get("datatype")) || (row.get("contains_geometry") instanceof Boolean typed
            ?typed:value instanceof Map<?,?> envelope && envelope.containsKey("crs") && envelope.containsKey("geoJson"));
        if(geometry && "urban.object.read".equals(capability) && Boolean.FALSE.equals(row.get("geometry_current_valid")))continue;
        if(geometry && (!LinkedPropertyAccess.permits(evidence,objectId,revision,iri,"urban.geometry.read",auth)
            || !auth.permits("urban.geometry.read","object",objectId,label,
                dataScope(row,Map.of("projection","geometry","propertyIri",iri,"revisionRef",revision.toString()))))){
          geometryDenied.add("object://"+objectId+"/property/"+iri,label);
          continue;
        }
        out.put(iri,value);
        datatypes.put(iri,row.get("datatype"));
        if(concepts!=null && !"urban.object.history.read".equals(capability))
          concepts.add(labels,row,auth.tenantId(),"record",iri,value);
      }
      projection.put("properties",out);
      projection.put("propertyDatatypes",datatypes);
      if(!labels.isEmpty())projection.put("conceptLabels",labels);
    }
    denied.write(db,auth,capability);
    geometryDenied.write(db,auth,"urban.geometry.read");
  }
  private void geometry(UUID id,Map<String,Object> out,ServingAuthorizationContext auth){
    var rows=db.sql("select g.geometry_revision_id,g.geometry_role,g.valid_from,g.valid_to,ST_AsGeoJSON(g.geometry) geojson,ST_AsGeoJSON(coalesce(g.canonical_geometry,g.geometry),15,0) canonical_geojson,g.canonical_srid,g.source_crs,g.evidence_json::text transformation,g.access_label,h.source_id as _policy_source,h.ingestion_run_id as _policy_job from ouf_udp.urban_geometry_role_current c join ouf_udp.urban_geometry g on g.geometry_revision_id=c.geometry_revision_id join ouf_udp.handoff_intake h on h.handoff_id=g.handoff_id where c.urban_object_id=:u and (g.valid_from is null or g.valid_from<=transaction_timestamp()) and (g.valid_to is null or g.valid_to>transaction_timestamp()) order by g.geometry_role").param("u",id).query().listOfRows();
    List<Map<String,Object>> geometries=new ArrayList<>();
    for(var row:rows){String label=(String)row.get("access_label");String role=(String)row.get("geometry_role");
      if(auth.permits("urban.geometry.read","object",id,label,dataScope(row,Map.of("projection","geometry","geometryRole",role)))){
        var item=new LinkedHashMap<String,Object>();item.put("role",role);item.put("revisionId",row.get("geometry_revision_id"));item.put("geometry",readAny(String.valueOf(row.get("geojson"))));item.put("geometryCrs","EPSG:4326");item.put("canonicalGeometry",Map.of("crs","EPSG:"+row.get("canonical_srid"),"axisOrder","XY","geoJson",readAny(String.valueOf(row.get("canonical_geojson")))));item.put("provenance",readAny(String.valueOf(row.get("transformation"))));item.put("validFrom",row.get("valid_from"));item.put("validTo",row.get("valid_to"));geometries.add(item);
        if("PRIMARY".equals(role)){out.put("geometry",item.get("geometry"));out.put("geometryCrs",item.get("geometryCrs"));out.put("canonicalGeometry",item.get("canonicalGeometry"));out.put("geometryProvenance",item.get("provenance"));}
      }else audit(auth,"urban.geometry.read","geometry://"+id+"/"+role,label,"REDACTED");
    }
    if(!geometries.isEmpty())out.put("geometries",geometries);
  }
  private static Map<String,String> dataScope(Map<String,Object> row,Map<String,String> base){var scope=new HashMap<>(base);if(row.get("_policy_source")!=null)scope.put("sourceRef",row.get("_policy_source").toString());if(row.get("_policy_job")!=null)scope.put("jobRef",row.get("_policy_job").toString());return scope;}
  private static Map<String,Object> identity(Map<String,Object> row){Map<String,Object> out=new LinkedHashMap<>();out.put("urbanObjectId",row.get("urban_object_id"));out.put("canonicalType",row.get("canonical_type"));out.put("status",row.get("status"));out.put("revision",row.get("revision"));if(row.get("redirect_to")!=null)out.put("redirectTo",row.get("redirect_to"));return out;}
  private void audit(ServingAuthorizationContext auth,String capability,String resource,String label,String outcome){db.sql("insert into ouf_udp.serving_access_audit(audit_id,principal_type,principal_subject,tenant_id,capability,resource_ref,classification,outcome,authorization_decision_ref,correlation_id) values(gen_random_uuid(),:p,:s,:t,:c,:r,:l,:o,:d,:x)").param("p",auth.principalType()).param("s",auth.subject()).param("t",auth.tenantId()).param("c",capability).param("r",resource).param("l",label==null?"UNRESOLVED":label).param("o",outcome).param("d",auth.decisionRef(capability)).param("x",auth.correlationId()).update();}
  private static int size(int n,int max){if(n<1||n>max)throw new IllegalArgumentException("UDP_PAGE_SIZE_OUT_OF_RANGE");return n;}
  private Map<String,Object> read(String v){try{return json.readValue(v,new TypeReference<>(){});}catch(Exception e){throw new IllegalStateException(e);}}private Object readAny(String v){try{return json.readValue(v,Object.class);}catch(Exception e){throw new IllegalStateException(e);}}
  public record SearchPage(List<Map<String,Object>> items,String nextCursor,boolean partial,SearchOutcome outcome,
                           @JsonInclude(JsonInclude.Include.NON_NULL) Integer pollAfterSeconds,
                           @JsonInclude(JsonInclude.Include.NON_NULL) String publicationRef){
    public SearchPage(List<Map<String,Object>> items,String nextCursor,boolean partial,SearchOutcome outcome,Integer pollAfterSeconds){
      this(items,nextCursor,partial,outcome,pollAfterSeconds,null);
    }
    public SearchPage{items=List.copyOf(items);}
  }
  public record Page<T>(List<T> items,String nextCursor,boolean partial){public Page(List<T> items,String nextCursor){this(items,nextCursor,false);}public Page{items=List.copyOf(items);}}
}
