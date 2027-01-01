package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import it.comune.trieste.ouf.authorization.*;
import java.sql.Types;
import it.comune.trieste.ouf.udp.RelatedSearchService.Hit;
import java.util.*;
import java.util.function.UnaryOperator;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** Only the pointer-selected generation is addressable. Never expose instances to chat. */
@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotServing {
  final JdbcClient db;
  PageCursor cursors=PageCursor.LOCAL;
  @org.springframework.beans.factory.annotation.Value(PageCursor.CONFIG)
  private void cursorKey(String key){cursors=PageCursor.configured(key);}
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.references.enabled:true}") boolean references=true;
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.links-choice:false}") boolean linksChoice;

  JsonNode publishedV2(JsonNode selector,ServingAuthorizationContext auth){
    return new CsvLinks(this,selector,auth,false).page();
  }

  JsonNode relatedCount(JsonNode selector,ServingAuthorizationContext auth){
    return new CsvLinks(this,selector,auth,true).count();
  }
  @org.springframework.beans.factory.annotation.Autowired(required=false) ConceptLabels concepts;
  LotServing(JdbcClient db){this.db=db;}

  @org.springframework.beans.factory.annotation.Autowired(required=false) LocalAuthorization policy;
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.mapping-reader:}") String reader="";

  // This replica can serve OWNER data only under its own current identity.
  private boolean csvRule(String tenant){
    if(reader.isBlank())return false;
    try{
      var active=RuntimeIntakeAuthorization.activePolicy(policy);
      boolean allowed=RuntimeIntakeAuthorization.mappingReader(active.bundle(),tenant,"udp",reader);
      if(!active.sha256().equals(RuntimeIntakeAuthorization.activePolicy(policy).sha256()))
        throw policyUnavailable("UDP_POLICY_UNAVAILABLE");
      return allowed;
    }catch(SecurityException unreadable){throw policyUnavailable("UDP_POLICY_UNAVAILABLE");}
  }

  static ResponseStatusException policyUnavailable(String reason){
    return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,reason){
      @Override public org.springframework.http.HttpHeaders getHeaders(){
        var headers=new org.springframework.http.HttpHeaders();
        headers.set("Retry-After","5");
        headers.setCacheControl("no-store");
        return headers;
      }
    };
  }

  static JsonNode stored(String body){
    try{return JSON.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).readTree(body);}
    catch(java.io.IOException malformed){throw invalid();}
  }

  private static final String SELECT="""
      select urban_object_id,canonical_type,revision_id as current_revision_id,seq as revision,
        'ACTIVE' as status,source_id as _policy_source,run_id as _policy_job,
        body::text as lot_body,visible_hash,recorded_at,bundle_ref,binding.owned as _csv_owner,
        model.successor as _model,model.inputs as _inputs,
        (select pv.state_hash from ouf_udp.lot_generation g join ouf_udp.publication_visibility_current pv using(partition_id)
          where g.visible_hash=v.visible_hash) as _visibility%s
      from ouf_udp.codelist_visible_object v
      left join lateral (select coalesce(m.successor,'') successor,
        case when m.pins->'inputs' is not null then ouf_udp.model_inputs(v.visible_hash,m.pins->'inputs',m.columns)::text end inputs
        from ouf_udp.lot_model m where m.bundle_ref=v.bundle_ref) model on true
      cross join lateral (select exists(select from ouf_udp.lot_attestation a where a.tenant_id=v.tenant_id
        and a.source_id=v.source_id and a.bundle_ref=v.bundle_ref and a.capabilities->>'sourceBinding'='OWNER') as owned) binding
      where tenant_id=:tenant
      """;

  private List<Map<String,Object>> rows(String filter,ServingAuthorizationContext auth,UnaryOperator<JdbcClient.StatementSpec> values){
    return rows(filter,auth,concepts!=null,values);
  }

  /**
   * The only way to the objects. The rule of the files is asked after the query, and only for their rows: a policy that
   * cannot be read suspends a result that holds one of them, whole, and nothing else.
   */
  List<Map<String,Object>> rows(String filter,ServingAuthorizationContext auth,boolean conceptNode,
                                UnaryOperator<JdbcClient.StatementSpec> values){
    return rows(filter,auth,conceptNode,values,false);
  }

  List<Map<String,Object>> linkRows(String filter,ServingAuthorizationContext auth,
                                    UnaryOperator<JdbcClient.StatementSpec> values){
    return rows(filter,auth,false,values,true);
  }

  private List<Map<String,Object>> rows(String filter,ServingAuthorizationContext auth,boolean conceptNode,
                                        UnaryOperator<JdbcClient.StatementSpec> values,boolean links){
    String select=SELECT.formatted(!conceptNode?"":"""
        ,case when jsonb_exists(v.body,'conceptStatus') then coalesce(
          (select d.payload#>>'{lotOccurrence,node}' from ouf_udp.lot_delivery d
           where d.candidate_id=(select g.candidate_id from ouf_udp.lot_generation g where g.visible_hash=v.visible_hash)
             and d.handoff_id=v.body->>'handoffId'),
          -- An object kept from an earlier lot of an interface.
          (select d.payload#>>'{lotOccurrence,node}' from ouf_udp.lot_delivery d
           where d.handoff_id=v.body->>'handoffId' and d.handoff_id like 'api:%')) end as concept_node
        """);
    var rows=values.apply(db.sql(select+filter).param("tenant",auth.tenantId())).query().listOfRows();
    // A denied endpoint must not even consult the file owner's policy. A failure
    // of that policy still suspends the entire result for eligible OWNER rows.
    if(links)rows=rows.stream().filter(row->!ownerRow(row) || eligible(row,auth)).toList();
    if(rows.stream().anyMatch(LotServing::ownerRow) && !csvRule(auth.tenantId()))
      rows=rows.stream().filter(row->!ownerRow(row)).toList();
    rows.forEach(row->ServingSnapshot.generation(this,row));
    return rows;
  }

  private boolean eligible(Map<String,Object> row,ServingAuthorizationContext auth){
    var body=stored((String)row.get("lot_body"));
    if(body.has("columnAccess"))return visible(row,body,auth,"urban.object.read");
    return allowed(row,body.path("labels"),auth,"urban.object.read","object",row.get("urban_object_id"),
        Map.of("canonicalType",row.get("canonical_type").toString()));
  }

  static boolean ownerRow(Map<String,Object> row){return Boolean.TRUE.equals(row.get("_csv_owner"));}

  void requireReader(String tenant){
    if(!csvRule(tenant))throw invisible();
  }

  record CsvReceipt(String publicationRef,String lotId,long sequenceNo,String visibleHash,int count,int heldRows,String state){}
  /** @param visibleHash the key of its rows, never shown
   * @param shown what readers receive as visibleHash: it changes also with who may see the data */
  record Generation(String lotId,long sequence,String visibleHash,int represented,String shown,int heldRows,int kept,UUID comparison){
    int roots(){return Math.addExact(represented,kept);}
  }

  @org.springframework.beans.factory.annotation.Value("${ouf.udp.deferred-visibility.csv-max-rows:10000}")
  int csvMaxRows=10000;

  static boolean classified(Map<String,Object> row){
    return stored((String)row.get("lot_body")).has("columnAccess");
  }

  static ResponseStatusException invisible(){
    return new ResponseStatusException(HttpStatus.NOT_FOUND,"UDP_OBJECT_NOT_VISIBLE");
  }

  // The selector has no partition key. An ambiguous publication cannot attest a single lot.
  Generation generation(JsonNode selector,String tenant){
    var matches=db.sql("""
        select c.lot->>'lotId',g.seq,g.visible_hash,(c.outcome->>'represented')::integer-c.quarantined_rows,
          ouf_udp.read_hash(g.visible_hash,s.read_number,
            (select v.state_hash from ouf_udp.publication_visibility_current v where v.partition_id=s.id)),
          version.held_rows+case when jsonb_exists(version.document,'ahead') then c.quarantined_rows else 0 end,
          a.capabilities->>'sourceBinding'='OWNER',
          coalesce((a.capabilities#>>'{csvAsset,version,confirmedCounts,kept}')::integer,0)+c.quarantine_kept,
          (a.capabilities#>>'{csvAsset,version,comparisonRef}')::uuid
        from ouf_udp.lot_candidate c join ouf_udp.lot_partition s on s.id=c.partition_id
        -- Asked for one generation at a time, the view never opens the others.
        cross join lateral (select * from ouf_udp.lot_current x where x.visible_hash=s.visible_hash and x.candidate_id=c.id offset 0) g
        join ouf_udp.lot_generation version on version.visible_hash=g.visible_hash
        join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref
        join ouf_udp.lot_installation i on i.bundle_ref=p.bundle_ref
        join ouf_udp.lot_install_job j on j.attestation_ref=i.attestation_ref
        join ouf_udp.lot_attestation a on a.attestation_ref=i.attestation_ref
        where g.tenant_id=:tenant and g.source_id=:source and c.bundle_ref=:publication
          and p.bundle->>'onboardingVersionId'=:practice and p.bundle#>>'{source,mode}'='CSV'
          and p.bundle#>>'{scope,typeCode}'=:type and c.lot->'scope'=p.bundle->'scope'
          and j.state='INSTALLED' and j.reason is null and c.state='PROMOTED'
          and c.receipt is not null and c.refused_hash is null and c.outcome->>'status'='COMPLETE'
          and c.outcome->'blocks'='[]'::jsonb and c.lot=c.outcome->'lot'
        limit 2
        """).param("tenant",tenant).param("source",str(selector,"sourceId"))
        .param("publication",str(selector,"publicationRef")).param("practice",str(selector,"practiceRef"))
        .param("type",str(selector,"canonicalType"))
        .query((rs,i)->{
          // Also checked at the end of scans, including counts served entirely by LotOverview.
          if(rs.getBoolean(7))requireReader(tenant);
          return new Generation(rs.getString(1),rs.getLong(2),rs.getString(3),rs.getInt(4),rs.getString(5),rs.getInt(6),rs.getInt(8),rs.getObject(9,UUID.class));
        }).list();
    if(matches.size()!=1)throw invisible();
    return matches.getFirst();
  }

  CsvReceipt csvReceipt(JsonNode selector,ServingAuthorizationContext auth){
    return scan(selector,auth,null);
  }

  record Column(String propertyIri){}
  record Item(UUID id,Map<String,JsonNode> values){}
  record PublishedPage(String contract,String publicationRef,String visibleHash,int count,int heldRows,
                       List<Column> columns,List<Item> items,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.ALWAYS)
                       String nextCursor){}
  private static final String CONTRACT="ouf.published-data.v1";
  static final int PAGE_BYTES=3*1024*1024;
  static final String ROW_TOO_LARGE="PUBLISHED_DATA_ROW_TOO_LARGE";

  static int jsonBytes(Object value){
    try{return JSON.writeValueAsBytes(value).length;}
    catch(com.fasterxml.jackson.core.JsonProcessingException failure){throw new IllegalStateException(failure);}
  }

  PublishedPage published(JsonNode selector,ServingAuthorizationContext auth){
    auth.require("urban.object.search");
    if(!"HUMAN".equals(auth.principalType()))throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    var page=new PublishedRows(selector,auth);
    CsvReceipt receipt;
    try{
      receipt=scan(selector,auth,page);
    }catch(ResponseStatusException failure){
      // Replacement can remove the original selector. Withdrawal alone is never a conflict.
      if(failure.getStatusCode().value()==404 && page.after!=null && replaced(selector,auth))throw changed();
      throw failure;
    }
    return page.finish(receipt);
  }

  /** Another version of the same data is visible in the place of this publication. */
  boolean replaced(JsonNode selector,ServingAuthorizationContext auth){
    return db.sql("""
          select exists(select from ouf_udp.lot_generation old
            join ouf_udp.lot_partition s on s.id=old.partition_id
            cross join lateral (select * from ouf_udp.lot_current x where x.visible_hash=s.visible_hash and x.seq>old.seq offset 0) head
            join ouf_udp.lot_candidate c on c.id=old.candidate_id
            join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref
            where head.tenant_id=:tenant and head.source_id=:source
              and p.bundle_ref=:ref and p.bundle->>'onboardingVersionId'=:practice
              and p.bundle#>>'{scope,typeCode}'=:type and not p.revoked)
          """).param("tenant",auth.tenantId()).param("source",str(selector,"sourceId"))
          .param("ref",str(selector,"publicationRef")).param("practice",str(selector,"practiceRef"))
          .param("type",str(selector,"canonicalType")).query(Boolean.class).single();
  }

  static ResponseStatusException changed(){
    return new ResponseStatusException(HttpStatus.CONFLICT,"PUBLISHED_DATA_CHANGED");
  }

  private final class PublishedRows {
    final SortedSet<String> columns=new TreeSet<>();
    final List<Item> items=new ArrayList<>();
    final List<Integer> prefixBytes=new ArrayList<>();
    final int size;
    final String binding;
    final Scalars scalars;
    UUID after;
    String previousHash;
    boolean more;

    PublishedRows(JsonNode selector,ServingAuthorizationContext auth){
      String tenant=auth.tenantId();
      scalars=new Scalars(tenant);
      size=Math.min(50,selector.path("pageSize").asInt(50));
      binding=hash(List.of(CONTRACT,tenant,auth.subject(),str(selector,"sourceId"),str(selector,"canonicalType"),
          str(selector,"publicationRef"),str(selector,"practiceRef")));
      if(selector.has("cursor")){
        String token=str(selector,"cursor");
        try{
          var buffer=cursors.open(binding,token,52);
          after=new UUID(buffer.getLong(),buffer.getLong());
          byte[] digest=new byte[32];
          buffer.get(digest);
          previousHash="sha256:"+HexFormat.of().formatHex(digest);
        }catch(IllegalArgumentException malformed){
          throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_INVALID_SEARCH_REQUEST");
        }
      }
    }

    // Four reserved bytes preserve the 107-character v1 wire length.
    String encode(String visible,UUID id){
      var hex=HexFormat.of();
      var buffer=java.nio.ByteBuffer.allocate(52).putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits())
          .put(hex.parseHex(visible.substring(7))).putInt(1);
      return cursors.seal(binding,buffer);
    }

    void add(UUID id,Map<String,JsonNode> values,String visible){
      columns.addAll(values.keySet());
      // PostgreSQL uuid order is unsigned, unlike UUID.compareTo.
      if(after!=null && id.toString().compareTo(after.toString())<=0)return;
      if(more || items.size()==size){more=true;return;}
      values.replaceAll((key,value)->scalars.scalar(value,visible));
      var item=new Item(id,values);
      int bytes=(items.isEmpty()?0:prefixBytes.getLast()+1)+jsonBytes(item);
      if(bytes>PAGE_BYTES){more=true;return;}
      items.add(item);
      prefixBytes.add(bytes);
    }

    PublishedPage finish(CsvReceipt receipt){
      // Only the full scan knows the readable columns and count. The empty array
      // already includes both brackets, so add just the items and their commas.
      var headers=columns.stream().map(Column::new).toList();
      while(!items.isEmpty()){
        String next=more?encode(receipt.visibleHash(),items.getLast().id()):null;
        var envelope=new PublishedPage(CONTRACT,receipt.publicationRef(),receipt.visibleHash(),
            receipt.count(),receipt.heldRows(),headers,List.of(),next);
        if(jsonBytes(envelope)+prefixBytes.getLast()<=PAGE_BYTES)
          return new PublishedPage(CONTRACT,receipt.publicationRef(),receipt.visibleHash(),
              receipt.count(),receipt.heldRows(),headers,items,next);
        items.removeLast();
        prefixBytes.removeLast();
        more=true;
      }
      if(more)throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,ROW_TOO_LARGE);
      return new PublishedPage(CONTRACT,receipt.publicationRef(),receipt.visibleHash(),receipt.count(),receipt.heldRows(),headers,items,null);
    }
  }

  final class Scalars {
    final String tenant;
    private final Map<String,JsonNode> lists=new HashMap<>();
    private final Map<List<String>,JsonNode> rows=new HashMap<>();
    Scalars(String tenant){this.tenant=tenant;}

    JsonNode scalar(JsonNode value,String visible){
      if(value.has("localConcept")){
        var concepts=lists.computeIfAbsent(visible,key->stored(db.sql("""
            select coalesce(document->'nativeLists','{}')::text from ouf_udp.lot_current
            where tenant_id=:tenant and visible_hash=:hash
            """).param("tenant",tenant).param("hash",visible).query(String.class).optional().orElseThrow(LotServing::invisible)));
        String id=value.get("localConcept").asText();
        // A grouped lot keeps its lists as rows: read only the entries shown.
        value=(concepts.has(id)?concepts.get(id):rows.computeIfAbsent(List.of(visible,id),key->stored(db.sql("""
            select c.body::text from ouf_udp.lot_local_concept c join ouf_udp.lot_current g on g.visible_hash=:hash
            where g.tenant_id=:tenant and c.visible_hash=:hash and c.concept_id=:id
            """).param("tenant",tenant).param("hash",visible).param("id",id).query(String.class).optional()
            .orElseThrow(LotServing::invisible)))).path("notation");
      }
      if(value.has("geoJson"))value=value.path("geoJson").path("coordinates");
      if(value.isArray()){
        for(var element:value)if(!element.isValueNode())throw invisible();
      }else if(!value.isValueNode())throw invisible();
      return value;
    }
  }

  private CsvReceipt scan(JsonNode selector,ServingAuthorizationContext auth,PublishedRows page){
    String capability="urban.object.search";
    auth.require(capability);
    if(!"HUMAN".equals(auth.principalType()))throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    var pinned=generation(selector,auth.tenantId());
    if(page!=null && page.previousHash!=null && !page.previousHash.equals(pinned.shown()))throw changed();
    // typeCode identifies the record projection. canonical_type in lot_object is its class IRI.
    // Count only readable roots, even when a graph contains additional derived objects.
    if(pinned.roots()<=0 || pinned.represented()>csvMaxRows)throw invisible();
    var overview=LotOverview.of(this,selector,pinned,auth);
    int count=0;
    if(overview!=null){
      count=Math.toIntExact(overview.rows(capability));
      if(page!=null && count>0)page.columns.addAll(overview.columns(capability));
    }
    // With an overview only the rows of the page are read, otherwise all of them.
    if(overview==null || page!=null && count>0)
      for(var row:roots(selector,auth,pinned,concepts!=null,overview==null?null:new Seek(page.after,page.size+1))){
        var body=stored((String)row.get("lot_body"));
        var values=new LinkedHashMap<String,JsonNode>();
        for(var entry:body.path("properties").properties())if(property(row,body,auth,capability,entry.getKey())){
          values.put(entry.getKey(),entry.getValue());
          if(page==null)break;
        }
        if(values.isEmpty() && !visible(row,body,auth,capability))continue;
        if(page!=null)page.add((UUID)row.get("urban_object_id"),values,pinned.visibleHash());
        if(overview==null)count++;
        else if(page.more)break;
      }
    if(!pinned.equals(generation(selector,auth.tenantId()))){
      if(page!=null)throw changed();
      throw invisible();
    }
    if(count==0)throw invisible();
    return new CsvReceipt(str(selector,"publicationRef"),pinned.lotId(),pinned.sequence(),pinned.shown(),count,pinned.heldRows(),"VISIBLE");
  }

  /** One property of an object. Before the classification of the columns the labels were those of the whole object. */
  static boolean property(Map<String,Object> row,JsonNode body,ServingAuthorizationContext auth,String capability,String iri){
    if(body.has("columnAccess"))return readable(row,body,auth,capability,iri);
    var labels=body.path("labels");
    var id=row.get("urban_object_id");
    var scope=Map.of("propertyIri",iri,"revisionRef",row.get("current_revision_id").toString());
    return allowed(row,labels,auth,capability,"object",id,Map.of("canonicalType",row.get("canonical_type").toString()))
        && allowed(row,labels,auth,capability,"object",id,scope)
        && (!body.path("properties").path(iri).has("geoJson") || allowed(row,labels,auth,"urban.geometry.read","object",id,scope));
  }

  int roots=1_000;
  /** Only the rows after one of them, the first ones asked for together. */
  record Seek(UUID after,int first){}

  /**
   * The roots of a generation in order, a page at a time: a file can have more rows than fit in memory. The rows of a
   * generation never change, and a page of one no longer current is empty: whoever reads to the end has seen exactly
   * the represented and kept roots, otherwise the reading fails.
   * @param seek null for all of them
   */
  Iterable<Map<String,Object>> roots(JsonNode selector,ServingAuthorizationContext auth,Generation pinned,boolean conceptNode,Seek seek){
    return ()->new Iterator<>(){
      private List<Map<String,Object>> page=List.of();
      private int next,read,size=seek==null?roots:Math.min(roots,seek.first());
      private UUID after=seek==null?null:seek.after();
      private boolean last;

      @Override public boolean hasNext(){
        if(next<page.size())return true;
        if(!last){
          // The view would compute every object again for each page: choose the identifiers first, from the key.
          var ids=db.sql("""
              select urban_object_id from ouf_udp.lot_object where visible_hash=:hash and body->>'typeCode'=:type
                and (cast(:after as uuid) is null or urban_object_id>:after)
              order by urban_object_id limit :size
              """).param("hash",pinned.visibleHash()).param("type",str(selector,"canonicalType"))
              .param("after",after,Types.OTHER).param("size",size).query(UUID.class).list();
          page=ids.isEmpty()?List.of():rows(" and visible_hash=:hash and urban_object_id=any(:ids) order by urban_object_id",auth,conceptNode,
              q->q.param("hash",pinned.visibleHash()).param("ids",ids.toArray(UUID[]::new)));
          next=0;
          read+=page.size();
          last=ids.size()<size;
          size=Math.min(roots,size*2);
          if(page.size()!=ids.size() || read>pinned.roots() || last && seek==null && read!=pinned.roots())throw invisible();
          if(!ids.isEmpty())after=ids.getLast();
        }
        return next<page.size();
      }
      @Override public Map<String,Object> next(){
        if(!hasNext())throw new NoSuchElementException();
        return page.get(next++);
      }
    };
  }

  Optional<Map<String,Object>> current(UUID id,ServingAuthorizationContext auth){
    return current(id,auth,false);
  }

  Optional<Map<String,Object>> linkAnchor(UUID id,ServingAuthorizationContext auth){
    return current(id,auth,true);
  }

  private Optional<Map<String,Object>> current(UUID id,ServingAuthorizationContext auth,boolean links){
    if(!"HUMAN".equals(auth.principalType()))return Optional.empty();
    // One look for each partition, in its generation in place, however many loads came before.
    var active=rows("""
         and urban_object_id=:id and visible_hash=any(array(select s.visible_hash from ouf_udp.lot_partition s
           where exists(select from ouf_udp.lot_object o where o.visible_hash=s.visible_hash and o.urban_object_id=:id offset 0)))
        """,auth,!links && concepts!=null,q->q.param("id",id),links).stream().findFirst();
    if(active.isPresent())return active;
    // Only direct resolution may see the empty retirement record. Search and traversal use active objects.
    return db.sql("""
        with latest as (
          select e.*,c.partition_id,c.bundle_ref,g.seq,d.payload->>'operation' as operation
          from ouf_udp.lot_source_event e join ouf_udp.lot_candidate c on c.id=e.candidate_id
          join ouf_udp.lot_generation g on g.candidate_id=c.id
          join ouf_udp.lot_delivery d on d.candidate_id=e.candidate_id and d.handoff_id=e.handoff_id
          where e.urban_id=:id and c.state='PROMOTED' and e.outcome not in ('CONFLICT','SUPERSEDED')
          order by g.seq desc,(d.payload#>>'{sourceIdentity,sourceRevision}')::bigint desc limit 1)
        select e.urban_id urban_object_id,prior.canonical_type,e.revision_id current_revision_id,e.seq revision,
          'RETIRED' status,live.source_id _policy_source,now.lot->>'ingestionRunId' _policy_job,
          jsonb_build_object('properties','{}'::jsonb,'labels',e.labels)::text lot_body,
          live.visible_hash,e.recorded_at,now.bundle_ref,false _csv_owner,
          (select v.state_hash from ouf_udp.publication_visibility_current v where v.partition_id=live.partition_id) as _visibility,
          (select coalesce(m.successor,'') from ouf_udp.lot_model m where m.bundle_ref=now.bundle_ref) as _model
        from latest e join ouf_udp.lot_current live on live.partition_id=e.partition_id
        join ouf_udp.lot_candidate now on now.id=live.candidate_id
        cross join lateral (select o.canonical_type from ouf_udp.lot_object o
          join ouf_udp.lot_generation g using(visible_hash) join ouf_udp.lot_candidate c on c.id=g.candidate_id
          where o.urban_object_id=e.urban_id and g.partition_id=e.partition_id and c.state='PROMOTED'
          order by g.seq desc limit 1) prior
        where live.tenant_id=:t and e.operation='TOMBSTONE' and now.bundle_ref=e.bundle_ref
          and not exists(select from ouf_udp.lot_source_event denied where denied.urban_id=:id
            and denied.reason in ('REVOKED','TERMINAL_DISCARD'))
          and not exists(select from ouf_udp.urban_object_record o where o.tenant_id=:t and o.urban_object_id=:id and o.status='ACTIVE')
          and not exists(select from ouf_udp.lot_visible_object o where o.tenant_id=:t and o.urban_object_id=:id)
        """).param("id",id).param("t",auth.tenantId()).query().listOfRows().stream().findFirst()
        .map(row->{ServingSnapshot.generation(this,row);return row;});
  }

  /** The first objects of a type, with the generations in place that hold them.
   * One look in each generation in place gives its first object. As many different objects as the page holds are enough
   * to know where the page ends at the latest: only the generations that begin before that place are read further.
   * The hidden ones are passed over, each found by its key.
   */
  List<Map.Entry<UUID,String[]>> places(String type,UUID after,int size,String publication){
    return db.sql("""
        with start as materialized (
          select s.visible_hash,o.urban_object_id as id from ouf_udp.lot_partition s
          cross join lateral (select x.urban_object_id from ouf_udp.lot_object x
            where x.visible_hash=s.visible_hash and x.canonical_type=:type %s
              and not ouf_udp.hidden(x.visible_hash,x.urban_object_id)
            order by x.urban_object_id limit 1) o
          where cast(:publication as text) is null or exists(select from ouf_udp.lot_generation g
            join ouf_udp.lot_candidate c on c.id=g.candidate_id where g.visible_hash=s.visible_hash and c.bundle_ref=:publication offset 0)),
        bound as materialized (select coalesce((select id from start group by id order by id offset :size-1 limit 1),
          'ffffffff-ffff-ffff-ffff-ffffffffffff') as id)
        select o.urban_object_id,array_agg(f.visible_hash) as places from start f
        cross join lateral (select x.urban_object_id from ouf_udp.lot_object x
          where x.visible_hash=f.visible_hash and x.canonical_type=:type and x.urban_object_id>=f.id
            and x.urban_object_id<=(select id from bound)
            and not ouf_udp.hidden(x.visible_hash,x.urban_object_id)
          order by x.urban_object_id limit :size) o
        where f.id<=(select id from bound)
        group by o.urban_object_id order by o.urban_object_id limit :size
        """.formatted(after==null?"":"and x.urban_object_id>:after")).param("type",type).param("publication",publication,Types.VARCHAR).param("after",after,Types.OTHER)
        .param("size",size).query((rs,n)->Map.entry(rs.getObject(1,UUID.class),(String[])rs.getArray(2).getArray())).list();
  }

  List<Map<String,Object>> search(String type,UUID after,int limit,String publication,ServingAuthorizationContext auth){
    if(!"HUMAN".equals(auth.principalType()))return List.of();
    var found=new ArrayList<Map<String,Object>>();
    // As for the roots: the identifiers come from the index, and only these objects are computed. A lot that cannot be read
    // is passed over in growing steps.
    for(int size=limit;;size=Math.min(roots,size*2)){
      var ids=places(type,after,size,publication);
      if(!ids.isEmpty()){
        found.addAll(rows("""
             and canonical_type=:type and (cast(:publication as text) is null or bundle_ref=:publication)
             and urban_object_id=any(:ids) and visible_hash=any(:places) order by urban_object_id
            """,auth,q->q.param("type",type).param("publication",publication,Types.VARCHAR)
            .param("ids",ids.stream().map(Map.Entry::getKey).toArray(UUID[]::new))
            .param("places",ids.stream().flatMap(e->Arrays.stream(e.getValue())).distinct().toArray(String[]::new))));
        if(ServingSnapshot.preparing()){
          // Missing generations must count against the same budget as denied ordinary objects.
          var available=new HashSet<UUID>();
          for(var row:found)available.add((UUID)row.get("urban_object_id"));
          for(var place:ids)if(!available.contains(place.getKey()))
            found.add(Map.of("urban_object_id",place.getKey(),"_unreadable",true));
          found.sort(Comparator.comparing(row->row.get("urban_object_id").toString()));
        }
        after=ids.getLast().getKey();
      }
      if(ids.size()<size || found.size()>=limit)return found.subList(0,Math.min(limit,found.size()));
    }
  }

  boolean permits(Map<String,Object> row,ServingAuthorizationContext auth,String capability,
                                 String kind,Object id,Map<String,String> scope){
    if(!live(row,auth))return false;
    var labels=stored((String)row.get("lot_body")).path("labels");
    if(!allowed(row,labels,auth,capability,kind,id,scope))return false;
    if(row.get("_inputs")==null || !scope.containsKey("propertyIri"))return true;
    return inputsAllowed(row,labels,auth,capability,id,scope);
  }

  static boolean inputsAllowed(Map<String,Object> row,JsonNode labels,ServingAuthorizationContext auth,
                               String capability,Object id,Map<String,String> scope){
    var inputs=stored((String)row.get("_inputs"));
    var pending=new ArrayDeque<String>();
    pending.add(scope.get("propertyIri"));
    var checked=new HashSet<String>();
    while(!pending.isEmpty()){
      String property=pending.remove();
      if(!checked.add(property))continue;
      if(!inputs.path(property).isArray())return false;
      for(var input:inputs.get(property)){
        String iri=input.asText();
        if(iri.isEmpty() || !allowed(row,labels,auth,capability,"object",id,
            Map.of("propertyIri",iri,"revisionRef",row.get("current_revision_id").toString(),
                "canonicalType",row.get("canonical_type").toString())))return false;
        pending.add(iri);
      }
    }
    return true;
  }

  boolean live(Map<String,Object> row,ServingAuthorizationContext auth){
    if(!"HUMAN".equals(auth.principalType()))return false;
    if(ServingSnapshot.known(this,row))return true;
    var owner=db.sql("""
        select exists(select from ouf_udp.lot_candidate c join ouf_udp.lot_attestation a using(bundle_ref)
          where c.id=g.candidate_id and a.tenant_id=g.tenant_id and a.source_id=g.source_id
            and a.capabilities->>'sourceBinding'='OWNER')
        from ouf_udp.lot_current g where tenant_id=:t and visible_hash=:h
          and (cast(:model as text) is null or exists(select from ouf_udp.lot_candidate c join ouf_udp.lot_model m using(bundle_ref)
            where c.id=g.candidate_id and coalesce(m.successor,'')=:model))
        """).param("t",auth.tenantId()).param("h",row.get("visible_hash"))
        .param("model",row.get("_model"),Types.VARCHAR).query(Boolean.class).optional();
    return owner.isPresent() && (!owner.get() || csvRule(auth.tenantId()));
  }

  // Inputs can be suppressed by materialization (e.g. a local vocabulary).
  // Authorize their IRIs from the frozen mapping even when absent from properties.
  static boolean readable(Map<String,Object> row,JsonNode body,ServingAuthorizationContext auth,
                                  String capability,String property){
    return readableColumn(row,body,auth,capability,property,null);
  }

  // An absent linked cell has a column in the source row, but no target identity.
  static boolean readableColumn(Map<String,Object> row,JsonNode body,ServingAuthorizationContext auth,
                                String capability,String property,String node){
    var access=body.path("columnAccess");
    var pending=new ArrayDeque<String>();
    boolean scoped=access.has("byNode");
    String start=property;
    if(scoped){
      if(node==null)node=access.path("nodesByType").path(body.path("typeCode").asText()).textValue();
      if(node==null)return false;
      start=access.path("byNode").path(node).path(property).textValue();
      if(start==null || !property.equals(access.path("properties").path(start).textValue()))return false;
    }
    pending.add(start);
    var seen=new HashSet<String>();
    while(!pending.isEmpty()){
      String field=pending.remove();
      if(!seen.add(field))continue;
      String iri=scoped?access.path("properties").path(field).textValue():field;
      if(iri==null)return false;
      var deps=access.path("inputs").path(field);
      String label=access.path("labels").path(iri).asText("");
      if(!deps.isArray() || !Set.of("OPEN","RESTRICTED").contains(label))return false;
      Object id=row.get("urban_object_id");
      String type=row.get("canonical_type").toString(),revision=row.get("current_revision_id").toString();
      if(!start.equals(field)){
        var ref=body.path("inputRefs").path(field);
        type=ref.path("canonicalType").textValue();
        revision=ref.path("revisionId").textValue();
        String object=ref.path("objectId").textValue();
        if(type==null || type.isBlank() || revision==null || object==null)return false;
        try{
          id=UUID.fromString(object);
          if(!id.toString().equals(object) || !UUID.fromString(revision).toString().equals(revision))return false;
        }catch(IllegalArgumentException malformed){return false;}
      }
      var scope=Map.of("sourceRef",row.get("_policy_source").toString(),"jobRef",row.get("_policy_job").toString(),
          "canonicalType",type,"revisionRef",revision,"propertyIri",iri);
      if(!auth.permits(capability,"object",id,label,scope))return false;
      if((access.path("geometries").has(iri) || body.path("properties").path(iri).has("geoJson"))
          && !auth.permits("urban.geometry.read","object",id,label,scope))return false;
      for(var dep:deps)pending.add(dep.asText());
    }
    return true;
  }

  /** @param rowType the type of the rows of the file @param own the properties that the plan gives to each type */
  record Planned(String rowType,Map<String,Set<String>> own,Map<String,JsonNode> nodes){
    Planned(String rowType,Map<String,Set<String>> own){this(rowType,own,Map.of());}
    Set<String> of(String type){return own.getOrDefault(type,Set.of());}
    static Planned of(JsonNode plan){
      if(!"CSV".equals(plan.path("mode").textValue()))return new Planned(null,Map.of());
      var byNode=new HashMap<String,Set<String>>();
      for(var leaf:plan.path("include"))if(!CsvLocalKey.technical(leaf))
        byNode.computeIfAbsent(str(leaf.get("target"),"node"),k->new TreeSet<>()).add(str(leaf.get("target"),"propertyIri"));
      String row=str(plan,"type");
      var own=new HashMap<String,Set<String>>(Map.of(row,byNode.getOrDefault("record",Set.of())));
      var nodes=index(plan.path("nodes"),"id");
      for(var projection:plan.path("projections")){
        var path=nodes.containsKey(str(projection,"node"))?nodes.get(str(projection,"node")).path("path"):JSON.createArrayNode();
        int step=projection.get("step").intValue();
        // What lies on the way has no column of its own. Another row met on a path is described by its own columns.
        if(step==0 || step!=path.size() || path.get(step-1).has("recordGroup") || row.equals(str(projection,"typeCode")))continue;
        own.computeIfAbsent(str(projection,"typeCode"),k->new TreeSet<>()).addAll(byNode.getOrDefault(str(projection,"node"),Set.of()));
      }
      return new Planned(row,own,nodes);
    }
  }
  private final Map<String,Planned> planned=new java.util.concurrent.ConcurrentHashMap<>();
  /** The plan of a generation never changes. Two readers may look for it together: neither waits for the other. */
  Planned planned(String visible){
    var known=planned.get(visible);
    if(known!=null)return known;
    if(planned.size()>1_000)planned.clear();
    var found=Planned.of(read(db.sql("""
        select jsonb_build_object('type',p.bundle#>'{scope,typeCode}','mode',p.bundle#>'{source,mode}','include',p.bundle->'include',
          'nodes',p.bundle->'nodes','projections',p.bundle->'projections')::text
        from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
        join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref where g.visible_hash=:h
        """).param("h",visible).query(String.class).optional().orElseThrow(LotServing::invisible)));
    planned.put(visible,found);
    return found;
  }

  /** Whether the reader may see one of the columns of this object, full or empty. */
  private boolean entitled(Map<String,Object> row,JsonNode body,ServingAuthorizationContext auth,String capability){
    for(String iri:planned((String)row.get("visible_hash")).of(body.path("typeCode").asText()))
      if(property(row,body,auth,capability,iri))return true;
    return false;
  }

  /**
   * A row of the file is there for whoever may read one of its columns, and an empty cell changes nothing: otherwise the
   * row would be missing without a word. Any other object is there only if it shows a value.
   */
  boolean visible(Map<String,Object> row,JsonNode body,ServingAuthorizationContext auth,String capability){
    var names=body.path("properties").fieldNames();
    while(names.hasNext())if(property(row,body,auth,capability,names.next()))return true;
    return body.path("typeCode").asText().equals(planned((String)row.get("visible_hash")).rowType())
        && entitled(row,body,auth,capability);
  }

  static boolean anyReadable(Map<String,Object> row,JsonNode body,ServingAuthorizationContext auth,String capability){
    var names=body.path("properties").fieldNames();
    while(names.hasNext())if(readable(row,body,auth,capability,names.next()))return true;
    return false;
  }

  // Aggregate searches fence the entire evaluation with two reads of the same current generation.
  static boolean allowed(Map<String,Object> row,JsonNode labels,ServingAuthorizationContext auth,
                                 String capability,String kind,Object id,Map<String,String> scope){
    var attributes=new HashMap<>(scope);
    attributes.put("sourceRef",row.get("_policy_source").toString());
    attributes.put("jobRef",row.get("_policy_job").toString());
    if(!labels.isArray() || labels.isEmpty())return false;
    for(var label:labels)if(!auth.permits(capability,kind,id,str(label,"labelId"),attributes))return false;
    return true;
  }

  Map<String,Object> project(Map<String,Object> row,String capability,ServingAuthorizationContext auth){
    var id=row.get("urban_object_id");
    var revision=row.get("current_revision_id");
    var body=stored((String)row.get("lot_body"));
    boolean columns=body.has("columnAccess");
    if(columns){
      if(!live(row,auth))return null;
    }else if(!permits(row,auth,capability,"object",id,Map.of("canonicalType",row.get("canonical_type").toString())))return null;
    var properties=new LinkedHashMap<String,Object>();
    var datatypes=new LinkedHashMap<String,String>();
    var entries=body.get("properties").fields();
    while(entries.hasNext()){
      var e=entries.next();
      if(columns){
        if(!readable(row,body,auth,capability,e.getKey()))continue;
      }else{
        var attributes=Map.of("propertyIri",e.getKey(),"revisionRef",revision.toString());
        if(!permits(row,auth,capability,"object",id,attributes))continue;
        if(e.getValue().has("geoJson") && !permits(row,auth,"urban.geometry.read","object",id,attributes))continue;
      }
      properties.put(e.getKey(),JSON.convertValue(e.getValue(),Object.class));
      datatypes.put(e.getKey(),str(body.get("datatypes"),e.getKey()));
    }
    var out=new LinkedHashMap<String,Object>();
    out.put("urbanObjectId",id);
    out.put("canonicalType",row.get("canonical_type"));
    out.put("revision",row.get("revision"));
    out.put("status",row.getOrDefault("status","ACTIVE"));
    if(!capability.equals("urban.object.search"))out.put("revisionId",revision);
    out.put("properties",properties);
    out.put("propertyDatatypes",datatypes);
    if(row.get("_model") instanceof String successor && !successor.isEmpty() && properties.isEmpty()
        && !"RETIRED".equals(row.get("status")))return null;
    if(body.hasNonNull("lastValidAt")){
      if(properties.isEmpty())return null;
      out.put("warning","Oggetto non aggiornato");
      out.put("lastValidAt",str(body,"lastValidAt"));
    }
    if(concepts!=null && body.has("conceptStatus") && !"urban.object.history.read".equals(capability)){
      var labels=new LinkedHashMap<String,Object>();
      String node=(String)row.get("concept_node");
      for(var entry:properties.entrySet()){
        String property=entry.getKey();
        if(!body.get("conceptStatus").has(property))continue;
        var source=row;
        // Recovery overlays the canonical IRI without rewriting the original status.
        if("unresolved".equals(body.get("conceptStatus").path(property).asText())){
          var target=db.sql("""
              select p.target_ref from ouf_udp.codelist_authorized_projection p
              where p.visible_hash=:h and p.urban_object_id=:u and p.iri=:iri and p.concept=:value
              """).param("h",row.get("visible_hash")).param("u",id).param("iri",property)
              .param("value",entry.getValue()).query(String.class).optional();
          if(target.isEmpty())continue;
          source=new HashMap<>(row);
          source.put("bundle_ref",target.get());
        }
        concepts.add(labels,source,auth.tenantId(),node,property,entry.getValue());
      }
      if(!labels.isEmpty())out.put("conceptLabels",labels);
    }
    if("urban.object.read".equals(capability) && body.has("conceptStatus")){
      var states=new LinkedHashMap<String,String>();
      for(var entry:body.get("conceptStatus").properties()){
        String iri=entry.getKey();
        if(columns?readable(row,body,auth,capability,iri):
            permits(row,auth,capability,"object",id,Map.of("propertyIri",iri,"revisionRef",revision.toString())))
          states.put(iri,properties.containsKey(iri)?"resolved":"unresolved");
      }
      if(!states.isEmpty())out.put("conceptStatus",states);
    }
    if(columns)return (!properties.isEmpty() || visible(row,body,auth,capability)) && live(row,auth)?out:null;
    return permits(row,auth,capability,"object",id,Map.of("canonicalType",row.get("canonical_type").toString()))?out:null;
  }

  GovernedServingService.Page<Map<String,Object>> history(Map<String,Object> current,long before,
      java.time.OffsetDateTime asOf,int size,ServingAuthorizationContext auth){
    var body=stored((String)current.get("lot_body"));
    if(body.has("columnAccess") && (!live(current,auth) || !visible(current,body,auth,"urban.object.history.read")))
      throw invisible();
    var page=AuthorizedPage.<Map<String,Object>,Long,Map<String,Object>>scan(size,before,100,(seek,count)->db.sql("""
        with versions as (
          select o.urban_object_id,o.canonical_type,o.revision_id as current_revision_id,o.revision,g.seq,'ACTIVE' as status,
            live.visible_hash,o.recorded_at,o.body::text as lot_body,p.source_id as _policy_source,c.lot->>'ingestionRunId' as _policy_job
          from ouf_udp.lot_current live join ouf_udp.lot_generation g on g.partition_id=live.partition_id
          join ouf_udp.lot_candidate c on c.id=g.candidate_id join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref
          cross join lateral (select * from ouf_udp.codelist_object_history x
            where x.visible_hash=g.visible_hash and x.urban_object_id=:id offset 0) o
          where live.visible_hash=:h and p.enabled and not p.revoked and p.tenant_id=:t and c.bundle_ref=:bundle
          union all
          select e.urban_id,:type,e.revision_id,g.seq,g.seq,'RETIRED',live.visible_hash,e.recorded_at,
            jsonb_build_object('properties','{}'::jsonb,'labels',e.labels)::text,live.source_id,c.lot->>'ingestionRunId'
          from ouf_udp.lot_source_event e join ouf_udp.lot_generation g using(candidate_id)
          join ouf_udp.lot_candidate c on c.id=e.candidate_id
          join ouf_udp.lot_current live on live.partition_id=g.partition_id
          where live.visible_hash=:h and live.tenant_id=:t and c.bundle_ref=:bundle and c.state='PROMOTED'
            and e.urban_id=:id and e.outcome='RETIRED'),
        numbered as (
          select urban_object_id,canonical_type,current_revision_id,status,visible_hash,recorded_at,lot_body,_policy_source,_policy_job,
            -- Without withdrawals the numbers are those of the object, always.
            case when bool_or(status='RETIRED') over() then
              seq+row_number() over(order by seq,status desc,revision,recorded_at,current_revision_id)
                -dense_rank() over(order by seq) else revision end as revision
          from versions)
        select * from numbered where revision<:before
          and (cast(:asOf as timestamptz) is null or recorded_at<=:asOf)
        order by revision desc limit :limit
        """).param("h",current.get("visible_hash")).param("t",auth.tenantId()).param("bundle",current.get("bundle_ref"))
        .param("id",current.get("urban_object_id")).param("type",current.get("canonical_type"))
        .param("before",seek).param("asOf",asOf,Types.TIMESTAMP_WITH_TIMEZONE)
        .param("limit",count).query().listOfRows(),
        row->((Number)row.get("revision")).longValue(),row->{
      // History is already restricted to the current bundle.
      if(current.get("_inputs")!=null)row.put("_inputs",current.get("_inputs"));
      if(!body.has("columnAccess") && !allowed(row,body.path("labels"),auth,"urban.object.history.read","object",
          row.get("urban_object_id"),Map.of("canonicalType",row.get("canonical_type").toString())))return null;
      var view=project(row,"urban.object.history.read",auth);
      if(view==null)return null;
      return Map.of("revision_id",row.get("current_revision_id"),"revision_no",row.get("revision"),
          "status",row.get("status"),"recorded_at",row.get("recorded_at"),"properties",view.get("properties"),
          "propertyDatatypes",view.get("propertyDatatypes"));
    });
    String next=page.next()==null?null:cursors.encode(PageCursor.scope(auth,"history",current.get("urban_object_id"),String.valueOf(asOf)),page.next());
    if(!live(current,auth))throw invisible();
    return new GovernedServingService.Page<>(page.items(),next,page.partial());
  }

  List<Map<String,Object>> lineage(Map<String,Object> origin,String property,ServingAuthorizationContext auth){
    return lineageResult(origin,property,auth).items();
  }

  GovernedServingService.Lineage lineageResult(Map<String,Object> origin,String property,ServingAuthorizationContext auth){
    return lineageResult(origin,property,auth,null);
  }

  GovernedServingService.Lineage lineageResult(Map<String,Object> origin,String property,ServingAuthorizationContext auth,String continuation){
    String cap=property==null?"lineage.object.read":"lineage.property.read";
    var object=stored((String)origin.get("lot_body"));
    boolean columns=object.has("columnAccess");
    if(columns && (!live(origin,auth) || !visible(origin,object,auth,cap)))throw invisible();
    var id=origin.get("urban_object_id");
    var result=new ArrayList<Map<String,Object>>();
    boolean truncated=false;
    String binding=PageCursor.scope(auth,"lot-lineage",id,property,origin.get("visible_hash"));
    int offset=continuation==null?0:Math.toIntExact(cursors.before(binding,continuation));
    var names=new TreeSet<String>();
    if(offset==0)object.get("properties").fieldNames().forEachRemaining(names::add);
    for(String iri:names){
      if(property!=null && !property.equals(iri))continue;
      if(columns){
        if(!readable(origin,object,auth,cap,iri))continue;
      }else if(!permits(origin,auth,cap,"object",id,Map.of("propertyIri",iri)))continue;
      if(result.size()==200){truncated=true;break;}
      result.add(Map.of("propertyIri",iri,"lineageRef",str(object,"lineageId"),"handoffRef",str(object,"handoffId")));
    }
    var page=new GovernedServingService.Lineage(result,truncated);
    if(!truncated && concepts!=null && concepts.v2() && object.has("conceptStatus")){
      page=concepts.pending(result,(UUID)id,property,auth,(String)origin.get("visible_hash"),iri->{
        if(origin.get("_model")!=null && !object.path("conceptStatus").has(iri))return false;
        if(columns)return readable(origin,object,auth,cap,iri) && readable(origin,object,auth,"lineage.raw.read",iri);
        var scope=Map.of("propertyIri",iri,"revisionRef",origin.get("current_revision_id").toString());
        return permits(origin,auth,cap,"object",id,scope) && permits(origin,auth,"lineage.raw.read","object",id,scope);
      },-offset,cursors,binding);
    }
    if((ownerRow(origin) || columns || origin.get("_model")!=null) && !live(origin,auth))throw invisible();
    return page;
  }

  GovernedServingService.Page<Map<String,Object>> relationships(Map<String,Object> origin,boolean inbound,
      UUID after,int size,ServingAuthorizationContext auth){
    var page=links(origin,inbound,after==null?null:new Hit(after,null,null),size,auth,null);
    var edges=page.matches();
    String next=page.more()?cursors.encode(PageCursor.scope(auth,"relationships",origin.get("urban_object_id"),inbound),
        page.lastInspected()):null;
    return new GovernedServingService.Page<>(edges.stream().map(e->e.view(inbound)).toList(),next,page.partial());
  }

  record LinkPage(List<LotReferenceReader.Match> matches,boolean more,boolean partial,Hit stop,String projection){
    LinkPage(List<LotReferenceReader.Match> matches,boolean more,boolean partial){
      this(matches,more,partial,null,null);
    }
    UUID lastInspected(){return stop==null?matches.getLast().id():stop.relationshipId();}
    Hit next(boolean inbound){
      if(!more)return null;
      if(stop!=null)return stop;
      var last=matches.getLast();
      return new Hit(last.id(),last.other(inbound),last.type());
    }
  }

  LinkPage links(Map<String,Object> origin,boolean inbound,Hit position,int size,
                 ServingAuthorizationContext auth,RelatedSearchService.LogicalQueryPlan plan){
    if(plan!=null)return new RelatedLinks(this,origin,auth,plan).page(position);
    UUID after=position==null?null:position.relationshipId();
    var body=stored((String)origin.get("lot_body"));
    if("RETIRED".equals(origin.get("status")) && readObject(origin,body,auth))return new LinkPage(List.of(),false,false);
    if(!readableAnchor(origin,auth))throw invisible();
    String capability="urban.relationship.read";
    Comparator<LotReferenceReader.Match> order=Comparator.comparing(e->e.id().toString());
    // Computed matches arrive out of order. Keep only the authorized top size+1.
    var page=new TreeSet<LotReferenceReader.Match>(order);
    java.util.function.Consumer<LotReferenceReader.Match> take=e->{
      if(after!=null && e.id().toString().compareTo(after.toString())<=0)return;
      page.add(e);
      if(page.size()>size+1)page.pollLast();
    };
    var reader=references?new LotReferenceReader(this,auth,capability):null;
    if(reader!=null)reader.matches(origin,inbound,take,ignored->{});
    var stopped=scanStored(origin,inbound,after,size,auth,capability,AuthorizedPage.Window.start(),
        iri->reader==null || !reader.manages(iri),
        (match,other)->take.accept(match),ignored->{},
        seek->page.size()>size && seek.toString().compareTo(page.last().id().toString())>=0);
    if(!live(origin,auth))throw invisible();
    if(stopped!=null){
      // A computed edge beyond the inspected range will be merged on resume.
      page.removeIf(e->e.id().toString().compareTo(stopped.toString())>0);
      UUID seek=stopped;
      if(page.size()>size){
        page.pollLast();
        seek=page.last().id();
      }
      return new LinkPage(List.copyOf(page),true,true,new Hit(seek,null,null),null);
    }
    boolean more=page.size()>size;
    if(more)page.pollLast();
    return new LinkPage(List.copyOf(page),more,false);
  }

  void storedMatches(Map<String,Object> origin,boolean inbound,UUID after,int size,ServingAuthorizationContext auth,
                     String capability,java.util.function.Predicate<String> include,
                     java.util.function.BiConsumer<LotReferenceReader.Match,Map<String,Object>> emit,
                     java.util.function.Consumer<LotReferenceReader.Match> denied,
                     java.util.function.Predicate<UUID> enough){
    // Reference resolution needs all the evidence, including contradictions.
    // Its transaction timeout must abort the read, never certify a partial graph.
    scanStored(origin,inbound,after,size,auth,capability,null,include,emit,denied,enough);
  }

  private UUID scanStored(Map<String,Object> origin,boolean inbound,UUID after,int size,ServingAuthorizationContext auth,
                     String capability,AuthorizedPage.Window window,java.util.function.Predicate<String> include,
                     java.util.function.BiConsumer<LotReferenceReader.Match,Map<String,Object>> emit,
                     java.util.function.Consumer<LotReferenceReader.Match> denied,
                     java.util.function.Predicate<UUID> enough){
    var body=stored((String)origin.get("lot_body"));
    UUID seek=after;
    int block=Math.max(64,size+1);
    while(true){
      int count=window==null?block:window.count(block);
      if(count==0)return seek;
      var edges=storedEdges(origin,inbound,seek,count+1,auth);
      boolean end=edges.size()<=count;
      if(!end)edges=edges.subList(0,count);
      authorizeStored(origin,body,inbound,auth,capability,include,emit,denied,edges);
      if(end)return null;
      seek=(UUID)edges.getLast().get("relationship_id");
      if(enough.test(seek))return null;
      if(window!=null)window.advance(count,false);
    }
  }

  void authorizeStored(Map<String,Object> origin,JsonNode body,boolean inbound,ServingAuthorizationContext auth,
                       String capability,java.util.function.Predicate<String> include,
                       java.util.function.BiConsumer<LotReferenceReader.Match,Map<String,Object>> emit,
                       java.util.function.Consumer<LotReferenceReader.Match> denied,List<Map<String,Object>> edges){
    // Resolve the block through the active object view. A retirement is never
    // an endpoint. Never fall back to history for a hidden or missing object.
    String oppositeId=inbound?"source_object_id":"target_object_id";
    var ids=edges.stream().filter(e->include.test((String)e.get("relation_iri")))
        .map(e->(UUID)e.get(oppositeId)).distinct().toArray(UUID[]::new);
    var ends=new HashMap<UUID,Map<String,Object>>();
    // Like current(), probe the lot key in each current partition. The other
    // end can be in a different lot. Only linkRows may supply its body.
    if(ids.length>0)for(var row:linkRows("""
         and urban_object_id=any(:ids) and visible_hash=any(array(select s.visible_hash from ouf_udp.lot_partition s
           where exists(select from ouf_udp.lot_object o
             where o.visible_hash=s.visible_hash and o.urban_object_id=any(:ids) offset 0)))
        """,auth,q->q.param("ids",ids))){
      if("ACTIVE".equals(row.get("status")))ends.put((UUID)row.get("urban_object_id"),row);
    }
    for(var edge:edges){
      var source=(UUID)edge.get("source_object_id");
      var target=(UUID)edge.get("target_object_id");
      String iri=(String)edge.get("relation_iri");
      if(!include.test(iri))continue;
      var other=ends.get(inbound?source:target);
      var match=new LotReferenceReader.Match((UUID)edge.get("relationship_id"),source,iri,iri,target,
          other==null?"":(String)other.get("canonical_type"));
      if(other==null || !readEnd(origin,body,inbound,edge,auth,capability,false)
          || !readEnd(other,stored((String)other.get("lot_body")),!inbound,edge,auth,capability,false)){
        denied.accept(match);
        continue;
      }
      emit.accept(match,other);
    }
  }

  boolean readableAnchor(Map<String,Object> row,ServingAuthorizationContext auth){
    return "ACTIVE".equals(row.get("status")) && readObject(row,stored((String)row.get("lot_body")),auth);
  }

  private boolean readObject(Map<String,Object> row,JsonNode body,ServingAuthorizationContext auth){
    if(body.has("lastValidAt") || row.get("_model") instanceof String successor && !successor.isEmpty())
      return project(row,"urban.object.read",auth)!=null;
    if(body.has("columnAccess"))return live(row,auth) && visible(row,body,auth,"urban.object.read");
    return permits(row,auth,"urban.object.read","object",row.get("urban_object_id"),
        Map.of("canonicalType",row.get("canonical_type").toString()));
  }

  boolean readEnd(Map<String,Object> row,JsonNode body,boolean inbound,Map<String,Object> edge,
                  ServingAuthorizationContext auth,String capability,boolean reference){
    if(!row.get("urban_object_id").equals(edge.get(inbound?"target_object_id":"source_object_id"))
        || !readObject(row,body,auth))return false;
    return authorizeEnd(row,body,inbound,edge,auth,capability,reference?Publication.LEGACY:Publication.MAPPED);
  }

  enum Publication {
    MAPPED, LEGACY, FOLLOW_COLUMNS, RESTRICTED, DENIED;

    static Publication governed(String choice){
      if("FOLLOW_COLUMNS".equals(choice))return FOLLOW_COLUMNS;
      if("RESTRICTED".equals(choice))return RESTRICTED;
      return DENIED;
    }
  }

  boolean authorizeEnd(Map<String,Object> row,JsonNode body,boolean inbound,Map<String,Object> edge,
                       ServingAuthorizationContext auth,String capability,Publication publication){
    if(publication==Publication.DENIED)return false;
    if(body.has("columnAccess"))return endpoint(row,body,inbound?"target":"source",edge,auth,capability,publication);
    var scope=Map.of("sourceObjectRef",edge.get("source_object_id").toString(),
        "targetObjectRef",edge.get("target_object_id").toString(),"relationIri",edge.get("relation_iri").toString());
    if(!allowed(row,body.path("labels"),auth,capability,"relationship",edge.get("relationship_id"),scope))return false;
    // Without a column policy there is no evidence for opening a governed link.
    return publication==Publication.MAPPED || publication==Publication.LEGACY
        || relationship(row,edge,auth,capability,scope,CsvColumnAccess.RESTRICTED);
  }

  private List<Map<String,Object>> storedEdges(Map<String,Object> origin,boolean inbound,UUID after,int size,
                                                ServingAuthorizationContext auth){
    String anchor=inbound?"target_object_id":"source_object_id";
    return db.sql("""
        select e.relationship_id,e.source_object_id,e.relation_iri,e.target_object_id from (
        select e.* from (
        %2$s
        ) e where e.%1$s=:id and exists(select from ouf_udp.lot_current g where g.visible_hash=:h and g.tenant_id=:tenant)
          and (cast(:after as uuid) is null or e.relationship_id>:after)
        order by e.relationship_id offset 0) e
        -- A link with a hidden object is not there: a page that lost it would look incomplete. In order, until the page is full.
        %3$s
        order by e.relationship_id limit :lim
        """.formatted(anchor,EDGE_SOURCES.formatted(anchor),
            VISIBLE_EDGES.formatted(inbound?"source_object_id":"target_object_id")))
        .param("h",origin.get("visible_hash")).param("tenant",auth.tenantId())
        .param("id",origin.get("urban_object_id")).param("after",after,Types.OTHER).param("lim",size).query().listOfRows();
  }

  static final String EDGE_SOURCES="""
          select relationship_id,source_object_id,relation_iri,target_object_id,visible_hash as other from ouf_udp.lot_edge where visible_hash=:h
          union all
          select relationship_id,source_object_id,relation_iri,target_object_id,visible_hash from ouf_udp.codelist_visible_edge where visible_hash=:h
          union all
          select relationship_id,source_object_id,relation_iri,target_object_id,dependency_hash from ouf_udp.lot_link where visible_hash=:h
          union all
          select r.relationship_id,r.source_object_id,r.relation_iri,r.target_object_id,r.visible_hash from ouf_udp.lot_link r
          where r.dependency_hash=:h and r.%1$s=:id
            and exists(select from ouf_udp.lot_current live where live.visible_hash=r.visible_hash offset 0)
        """;
  static final String VISIBLE_EDGES="""
        where not ouf_udp.hidden(:h,e.%1$s) and not ouf_udp.hidden(e.other,e.%1$s)
          and not exists(select from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
            join ouf_udp.lot_model m on m.bundle_ref=c.bundle_ref
            left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
            where g.visible_hash in (:h,e.other)
              and not jsonb_exists(ouf_udp.model_allowed(m.links,v.links),e.relation_iri))
        """;

  static boolean open(JsonNode body,String relation){
    return "OPEN".equals(body.path("columnAccess").path("relations").path(relation).path("label").textValue());
  }

  /**
   * An element without any value has nothing to hide or to show, as an address known only by its city. An open link passes
   * through it: Onboarding opens a link only when every column on its path is open.
   */
  static boolean bridge(Map<String,Object> row,JsonNode body,ServingAuthorizationContext auth,String relation){
    return body.path("properties").isEmpty()
        && open(body,relation)
        && auth.permits("urban.object.read","object",row.get("urban_object_id"),"OPEN",
            Map.of("sourceRef",row.get("_policy_source").toString(),"jobRef",row.get("_policy_job").toString(),
                "canonicalType",row.get("canonical_type").toString(),"revisionRef",row.get("current_revision_id").toString()));
  }

  /** Empty cells are no obstacle on the way to what lies below. An element without values still opens no reserved link. */
  boolean passes(Map<String,Object> row,JsonNode body,ServingAuthorizationContext auth,String capability,String relation){
    return visible(row,body,auth,capability) || open(body,relation) && entitled(row,body,auth,capability)
        || bridge(row,body,auth,relation);
  }

  /** A step on a path of the installed plan. Both ends are readable, or are only passed through. */
  boolean authorizedStep(Map<String,Object> origin,JsonNode body,Map<String,Object> other,JsonNode otherBody,
                         boolean inbound,Map<String,Object> edge,ServingAuthorizationContext auth){
    String relation=edge.get("relation_iri").toString();
    return passes(origin,body,auth,"urban.object.read",relation) && passes(other,otherBody,auth,"urban.object.read",relation)
        && joined(origin,body,other,otherBody,inbound,edge,auth);
  }

  private boolean joined(Map<String,Object> origin,JsonNode body,Map<String,Object> other,JsonNode otherBody,
                         boolean inbound,Map<String,Object> edge,ServingAuthorizationContext auth){
    return origin.get("urban_object_id").equals(edge.get(inbound?"target_object_id":"source_object_id"))
        && other.get("urban_object_id").equals(edge.get(inbound?"source_object_id":"target_object_id"))
        && endpoint(origin,body,inbound?"target":"source",edge,auth)
        && endpoint(other,otherBody,inbound?"source":"target",edge,auth);
  }

  boolean endpoint(Map<String,Object> row,JsonNode body,String side,Map<String,Object> edge,ServingAuthorizationContext auth){
    return endpoint(row,body,side,edge,auth,"urban.relationship.read",Publication.MAPPED);
  }

  private boolean endpoint(Map<String,Object> row,JsonNode body,String side,Map<String,Object> edge,ServingAuthorizationContext auth,
                           String capability,Publication publication){
    var scope=Map.of("sourceObjectRef",edge.get("source_object_id").toString(),
        "targetObjectRef",edge.get("target_object_id").toString(),"relationIri",edge.get("relation_iri").toString());
    var rule=body.path("columnAccess").path("relations").path(scope.get("relationIri"));
    // A cross-file rule with no publication decision starts restricted.
    // An existing mapping always imposes its own side's inputs as well.
    String label=publication==Publication.FOLLOW_COLUMNS && linksChoice?"OPEN":CsvColumnAccess.RESTRICTED;
    if(publication==Publication.MAPPED || !rule.isMissingNode()){
      label=rule.path("label").textValue();
      if(!(CsvColumnAccess.RESTRICTED.equals(label) || linksChoice && "OPEN".equals(label)) || !rule.path(side).isArray())return false;
      for(var input:rule.get(side))if(!input.isTextual() || !readable(row,body,auth,"urban.object.read",input.asText()))return false;
    }
    if(publication==Publication.RESTRICTED && !CsvColumnAccess.RESTRICTED.equals(label)){
      if(!relationship(row,edge,auth,capability,scope,label))return false;
      label=CsvColumnAccess.RESTRICTED;
    }
    return relationship(row,edge,auth,capability,scope,label);
  }

  private boolean relationship(Map<String,Object> row,Map<String,Object> edge,ServingAuthorizationContext auth,
                               String capability,Map<String,String> scope,String label){
    var attributes=new HashMap<>(scope);
    attributes.put("sourceRef",row.get("_policy_source").toString());
    attributes.put("jobRef",row.get("_policy_job").toString());
    attributes.put("revisionRef",row.get("current_revision_id").toString());
    return auth.permits(capability,"relationship",edge.get("relationship_id"),
        label,attributes);
  }
}
