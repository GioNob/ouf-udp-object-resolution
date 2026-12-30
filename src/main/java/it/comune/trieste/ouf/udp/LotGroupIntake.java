package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotBulk.*;
import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

/**
 * Bulk intake of one lot.
 *
 * <pre>
 * lot    (absent) -- first partial manifest of an interface --> WAITING, BULK
 *        WAITING, SINGLE, no element -- manifest --> WAITING, BULK. Never the other way round
 *        HELD CAPACITY -- manifest --> WAITING: 10,000 elements is the limit of the single route. An outcome with more,
 *        received before the manifest, leaves the lot WAITING: only a lot of an earlier version is found HELD
 *        WAITING -- LotClosure, after the last group --> READY or HELD
 * group  (absent) -- manifest --> DECLARED -- commit --> RECEIVED
 *        DECLARED -- later final manifest without it --> (absent)
 * </pre>
 *
 * Order of the locks: source, lot_candidate, lot_group, lot_row by ordinal, lot_delivery by handoff, lake_object.
 * A group holds the source lock in shared mode, everything else in exclusive mode. All the calculation is done
 * before the lock, on immutable data. Permission, profile and state are read again under it.
 */
@Service
@ConditionalOnProperty(name={"ouf.udp.deferred-visibility.enabled","ouf.udp.lot-bulk.enabled"},havingValue="true")
final class LotGroupIntake {
  @Value("${ouf.udp.lot-bulk.max-elements:1000000}") long maxElements=1_000_000;
  @Autowired(required=false) CodelistLotRecovery codelistRecovery;
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final LotIntake single;
  private final LotContract contract;
  private final HandoffIntakeService evidence;
  private final LakeCatalogRepository lake;
  private final LakeOriginals originals;
  final LotBulk bulk;

  LotGroupIntake(JdbcClient db,TransactionTemplate tx,LotIntake single,LotContract contract,HandoffIntakeService evidence,
                 LakeCatalogRepository lake,LakeOriginals originals,FrozenContractValidator validator){
    this.db=db;
    this.tx=tx;
    this.single=single;
    this.contract=contract;
    this.evidence=evidence;
    this.lake=lake;
    this.originals=originals;
    bulk=new LotBulk(validator);
  }

  private record Stored(LotIntake.Scope key,JsonNode lot,JsonNode outcome,String state,String reason,boolean bulk,int accepted,
                        String manifest,boolean complete,ObjectNode common){
    // WAITING NO_MATCH comes after READY: every element is already counted.
    boolean open(){return "WAITING".equals(state) && !"NO_MATCH".equals(reason);}
    // A withdrawal is recorded even while the lot is stopped, as on the single route.
    boolean admits(boolean exclusive){return open() || exclusive && "HELD".equals(state);}
  }

  private Optional<Stored> stored(String id,String lock){return stored(id,"outcome::text",lock);}

  // The outcome of a file has the distribution of every column, a megabyte for 10,000 rows. Only a manifest needs it.
  private Optional<Stored> header(String id,String lock){return stored(id,"null",lock);}

  private Optional<Stored> stored(String id,String outcomeText,String lock){
    return db.sql("select lot::text,"+outcomeText+"""
        ,state,reason,transport,accepted,manifest_hash,manifest_final,common::text
        from ouf_udp.lot_candidate where id=:id\s"""+lock).param("id",id).query((rs,n)->{
      var lot=read(rs.getString(1));
      String outcome=rs.getString(2),common=rs.getString(9);
      return new Stored(LotIntake.Scope.of(lot),lot,outcome==null?null:read(outcome),rs.getString(3),rs.getString(4),
          "BULK".equals(rs.getString(5)),rs.getInt(6),rs.getString(7),rs.getBoolean(8),common==null?null:(ObjectNode)read(common));
    }).optional();
  }

  private static Refused conflict(){return new Refused(409,CONFLICT);}
  private static Refused closed(Stored lot){
    return new Refused(409,"DRAINING".equals(lot.reason())?"UDP_LOT_DRAINING":"UDP_LOT_CLOSED");
  }

  // A wait on a lock must not outlive the request. The sender repeats the same message.
  private <T> T write(Supplier<T> work){return write(status->work.get());}

  private <T> T write(Function<TransactionStatus,T> work){
    try{
      return OwnerDeadline.limit(tx).execute(status->{
        db.sql("set local lock_timeout='5s'").update();
        // Everything here is looked for by its key. A connection keeps the plan of a foreign key: made while the table is
        // small it would read the whole table, for each element, also when it has grown.
        db.sql("set local enable_seqscan=off").update();
        T result=work.apply(status);
        OwnerDeadline.check();
        return result;
      });
    }catch(org.springframework.dao.DataAccessException failure){
      // Our own checks missed a value the database refuses. The same bytes would be refused forever.
      if(!LotDatabaseFailure.rejectedData(failure))throw failure;
      org.slf4j.LoggerFactory.getLogger(LotGroupIntake.class).warn("UDP_LOT_DATA_REJECTED failure={}",
          failure.getClass().getSimpleName()); // Its message can contain values of the source.
      throw new Refused(422,"UDP_LOT_INVALID");
    }
  }

  // --- Manifest -------------------------------------------------------------------------------------------------

  /** @param owner true when the caller acts on the run granted by Onboarding */
  JsonNode announce(Manifest m,String tenant,boolean owner,Runnable authorize){
    var lot=m.lot();
    need(tenant.equals(lot.at("/scope/tenant").textValue()),"UDP_LOT_SCOPE_MISMATCH");
    var key=LotIntake.Scope.of(lot);
    var pin=single.profile(key);
    boolean csv="CSV".equals(pin.at("/source/mode").asText());
    mode(m,csv);
    need(m.groups().stream().mapToLong(Declared::elements).sum()<=maxElements,"UDP_LOT_LIMIT_EXCEEDED");
    var proof=owner(key,lot,csv,owner,authorize);
    if(CodelistValueVerifier.present(pin))codelistRecovery.binding(pin,lot);
    else contract.binding(pin,lot);
    common(m,key,pin,csv,proof!=null);
    var response=write(()->{
      ApiQuarantineService.lockSource(db,key.tenant(),key.source());
      if(proof!=null)single.runs.client.protectCommit(proof,authorize);
      var previous=stored(key.id(),"for update");
      check(pin.equals(single.profile(key)));
      var partition=LotHead.periodicPartition(db,key.tenant(),key.source(),key.ref());
      if(partition.isPresent() && !partition.get().equals(str(lot,"partitionKey")))throw LotHead.denied();
      if(csv){
        single.head.csvInstalled(key.tenant(),key.source(),key.ref(),null,null);
        if(proof!=null)single.runs.verify(proof,lot,CsvOwnerClient.Operation.HANDOFF);
      }
      if(previous.isPresent() && !lot.equals(previous.get().lot()))return refuse(key.id(),m,csv);
      if(previous.isPresent() && m.hash().equals(previous.get().manifest()))return announced(key,m,true);
      if(m.complete() && (previous.isEmpty() || previous.get().outcome()==null))
        throw new Refused(409,"UDP_LOT_OUTCOME_REQUIRED");
      boolean retirement=retirement(key,m);
      if(partition.isPresent() && !retirement)single.periodicHead(key,lot);
      if(previous.isEmpty()){
        var refusal=single.open(key,lot,csv,partition.isPresent(),retirement);
        if(refusal!=null)return refuse(refusal.candidate(),m,csv);
      }
      var row=stored(key.id(),"for update").orElseThrow();
      if(row.bulk()){
        if(!row.common().equals(m.common()))throw conflict();
      }else if(row.accepted()>0 || db.sql("""
          select exists(select from ouf_udp.lot_delivery where candidate_id=:id)
            or exists(select from ouf_udp.lot_csv_manifest where candidate_id=:id)
          """).param("id",key.id()).query(Boolean.class).single())throw conflict();
      if(m.complete()){
        closes(m,row.outcome());
        if(csv)need(m.groups().stream().allMatch(g->g.last()<row.outcome().path("rows").longValue()),"UDP_LOT_INVALID");
      }
      boolean reopened="HELD".equals(row.state()) && "CAPACITY".equals(row.reason());
      if(reopened && LotPlace.taken(db,key.id()))throw closed(row);
      // One reference for each part and lot. One for each element would put every group in a queue on the same row.
      originals.retain(key.id(),key.tenant(),key.source(),str(lot,"ingestionRunId"),m.originals());
      boolean added=parts(key,m,row.complete());
      boolean changed=groups(key,m,row,reopened) || added || m.complete() || !row.bulk();
      // A late copy of an earlier partial manifest adds nothing and must not become the current one.
      if(!changed)return announced(key,m,true);
      db.sql("""
          update ouf_udp.lot_candidate set transport='BULK',manifest_hash=:hash,manifest_final=:final or manifest_final,
            common=cast(:common as jsonb),state=case when :reopened then 'WAITING' else state end,
            reason=case when :reopened then null else reason end
          where id=:id
          """).param("hash",m.hash()).param("final",m.complete()).param("common",m.common().toString())
          .param("reopened",reopened).param("id",key.id()).update();
      return announced(key,m,false);
    });
    if(response==null)throw conflict();
    return response;
  }

  // The lot of an interface stops with the evidence, as on the single route. Null commits it before the 409.
  private JsonNode refuse(String candidate,Manifest m,boolean csv){
    if(!csv && candidate!=null)single.conflict(candidate,JSON.createObjectNode().put("manifestHash",m.hash()));
    return null;
  }

  // Withdrawals enter even when the periodic admission is off or the lot is stopped.
  private boolean retirement(LotIntake.Scope key,Manifest m){
    var known=Set.copyOf(db.sql("select items_hash from ouf_udp.lot_group where candidate_id=:id").param("id",key.id())
        .query(String.class).list());
    return !m.groups().isEmpty() && m.groups().stream().allMatch(g->g.exclusive() || known.contains(g.itemsHash()));
  }

  private JsonNode announced(LotIntake.Scope key,Manifest m,boolean duplicate){
    var response=JSON.createObjectNode().put("manifestHash",m.hash()).put("duplicate",duplicate);
    db.sql("select count(*) as declared,count(*) filter(where state='RECEIVED') as received from ouf_udp.lot_group where candidate_id=:id")
        .param("id",key.id()).query().singleRow().forEach((name,count)->response.put(name,(Long)count));
    return response;
  }

  private CsvOwnerClient.Proof owner(LotIntake.Scope key,JsonNode lot,boolean csv,boolean owner,Runnable authorize){
    if(!owner){
      if(csv && CsvRunAuthority.ownerProfile(db,key.tenant(),key.source(),key.ref()))throw LotHead.denied();
      return null;
    }
    if(!csv || single.runs==null)throw LotHead.denied();
    return single.runs.confirm(lot,CsvOwnerClient.Operation.HANDOFF,authorize);
  }

  // What does not change from one element to the next is verified here, once.
  private void common(Manifest m,LotIntake.Scope key,JsonNode pin,boolean csv,boolean owner){
    var refs=m.common().get("contractRefs");
    boolean columns=CsvColumnAccess.enabled(pin);
    if(columns && !owner)throw LotHead.denied();
    if(CsvLocalKey.present(pin))
      single.technicalPins(key,m.lot(),JSON.createObjectNode().set("contractRefs",refs));
    check(key.ref().equals(str(refs,"bundleRef")) && db.sql("""
        select exists(select from ouf_udp.lot_installation i join ouf_udp.lot_attestation a using(attestation_ref)
          where i.bundle_ref=:r and a.capabilities->>'adapterProfileRef'=:adapter
            and (not :columns or a.capabilities->'columnLabels'=cast(:labels as jsonb)))
        """).param("r",key.ref()).param("adapter",str(refs,"adapterProfileRef")).param("columns",columns)
        .param("labels",m.common().get("dataAccessLabels").toString()).query(Boolean.class).single());
    if(csv)need(db.sql("""
        select exists(select from ouf_udp.lot_asset x join ouf_udp.lot_installation i using(attestation_ref)
          where i.bundle_ref=:r and x.file_hash=:file and x.unit_hash=:unit)
        """).param("r",key.ref()).param("file",m.fileHash()).param("unit",hash(pin.at("/source/unitProfileRef")))
        .query(Boolean.class).single(),"UDP_LOT_HASH_MISMATCH");
  }

  /** True when the manifest adds a part. */
  private boolean parts(LotIntake.Scope key,Manifest m,boolean complete){
    var present=new HashMap<Integer,Original>();
    parts(key.id(),List.of()).forEach(o->present.put(o.part(),o));
    var added=new ArrayList<Original>();
    for(var part:m.originals()){
      var before=present.remove(part.part());
      if(before==null)added.add(part);
      else if(!before.equals(part))throw conflict();
    }
    // Only a final manifest states the whole. Nothing can be added after it.
    if(m.complete()?!present.isEmpty():complete && !added.isEmpty())throw conflict();
    for(var part:added)db.sql("""
        insert into ouf_udp.lot_original(candidate_id,part,lake_object_id,content_hash,size_bytes) values(:id,:part,:lake,:hash,:bytes)
        """).param("id",key.id()).param("part",part.part()).param("lake",part.lake()).param("hash",part.hash())
        .param("bytes",part.bytes()).update();
    return !added.isEmpty();
  }

  private List<Original> parts(String candidate,Collection<Integer> only){
    return db.sql("select part,lake_object_id,content_hash,size_bytes from ouf_udp.lot_original where candidate_id=:id"
        +(only.isEmpty()?"":" and part in (:parts)")).param("id",candidate).param("parts",only)
        .query((rs,n)->new Original(rs.getInt(1),rs.getObject(2,UUID.class),rs.getString(3),rs.getLong(4))).list();
  }

  /** True when the manifest adds a group. */
  private boolean groups(LotIntake.Scope key,Manifest m,Stored lot,boolean reopened){
    var present=new HashMap<String,Declared>();
    var received=new HashSet<String>();
    db.sql("select items_hash,elements,first_row,last_row,mode,state from ouf_udp.lot_group where candidate_id=:id for update")
        .param("id",key.id()).query(rs->{
          present.put(rs.getString(1),new Declared(rs.getString(1),rs.getInt(2),rs.getLong(3),rs.getLong(4),"EXCLUSIVE".equals(rs.getString(5))));
          if("RECEIVED".equals(rs.getString(6)))received.add(rs.getString(1));
        });
    var added=new ArrayList<Declared>();
    for(var g:m.groups()){
      var before=present.remove(g.itemsHash());
      if(before==null)added.add(g);
      else if(!before.equals(g))throw conflict();
    }
    if(!m.complete() && added.isEmpty())return false;
    if(!reopened && !lot.admits(added.stream().allMatch(Declared::exclusive)))throw closed(lot);
    if(lot.complete() && !m.complete())throw conflict();
    present.keySet().removeAll(received);
    if(m.complete() && !present.isEmpty())db.sql("delete from ouf_udp.lot_group where candidate_id=:id and items_hash=any(:hashes)")
        .param("id",key.id()).param("hashes",present.keySet().toArray(String[]::new)).update();
    db.sql("""
        insert into ouf_udp.lot_group(candidate_id,items_hash,elements,first_row,last_row,mode)
        select :id,x.h,x.n,x.a,x.z,x.mode from unnest(cast(:h as text[]),cast(:n as integer[]),cast(:a as bigint[]),
          cast(:z as bigint[]),cast(:mode as text[])) as x(h,n,a,z,mode)
        """).param("id",key.id()).param("h",added.stream().map(Declared::itemsHash).toArray(String[]::new))
        .param("n",added.stream().map(Declared::elements).toArray(Integer[]::new))
        .param("a",added.stream().map(Declared::first).toArray(Long[]::new))
        .param("z",added.stream().map(Declared::last).toArray(Long[]::new))
        .param("mode",added.stream().map(g->g.exclusive()?"EXCLUSIVE":"SHARED").toArray(String[]::new)).update();
    return !added.isEmpty();
  }

  // --- Group ----------------------------------------------------------------------------------------------------

  private record Receipt(Declared declared,JsonNode response){}
  /**
   * What is written of an element. The trees behind the texts are many times larger and would last as long as the
   * transaction: only a withdrawal, which reads them again under the lock, keeps them.
   */
  private record Accepted(String handoff,long ordinal,String itemText,String payloadText,String raw,String key,String digest,
                          LotOccurrence.Proof proof,JsonNode item,JsonNode payload){
    static Accepted of(Element element,LotOccurrence.Proof proof,LotIntake.Scope scope,boolean exclusive){
      return new Accepted(element.handoff(),element.row().ordinal(),element.itemText(),element.payloadText(),
          str(element.payload(),"rawObjectRef").substring(7),element.key(),hash(List.of(scope.tenant(),scope.source(),element.key())),
          new LotOccurrence.Proof(proof.row(),proof.key(),proof.root(),null,proof.clock()),
          exclusive?element.item():null,exclusive?element.payload():null);
    }
    Rejected rejected(String code){return new Rejected(handoff,ordinal,itemText,code);}
  }
  record Rejected(String handoff,long ordinal,String itemText,String code){
    static Rejected of(Element element,String code){
      return new Rejected(element.handoff(),element.row().ordinal(),element.itemText(),code);
    }
  }

  boolean issued(String lot,Headers headers,String tenant){
    return db.sql("""
        select exists(select from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref)
          join ouf_udp.lot_group g on g.candidate_id=c.id
          where c.lot->>'lotId'=:lot and c.lot->>'ingestionRunId'=:run and p.tenant_id=:t and p.source_id=:s
            and g.items_hash=:hash and g.state='RECEIVED')
        """).param("lot",lot).param("run",headers.run()).param("t",tenant).param("s",headers.source())
        .param("hash",headers.key().substring(6)).query(Boolean.class).single();
  }

  JsonNode receive(Group g,Headers headers,long bytes,String tenant,boolean owner,Runnable authorize){
    var found=db.sql("""
        select c.id from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref)
        where c.lot->>'lotId'=:lot and c.lot->>'ingestionRunId'=:run and p.tenant_id=:t and p.source_id=:s and c.transport='BULK'
        """).param("lot",g.lotId()).param("run",headers.run()).param("t",tenant).param("s",headers.source())
        .query(String.class).list();
    if(found.isEmpty()){
      // The identifier alone tells a wrong header from a lot not announced yet. No other tenant is mentioned.
      need(!db.sql("""
          select exists(select from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref)
            where c.lot->>'lotId'=:lot and p.tenant_id=:t and c.transport='BULK')
          """).param("lot",g.lotId()).param("t",tenant).query(Boolean.class).single(),"UDP_LOT_SCOPE_MISMATCH");
      throw new Refused(409,"UDP_LOT_MANIFEST_REQUIRED");
    }
    if(found.size()>1)throw conflict();
    var lot=header(found.getFirst(),"").orElseThrow();
    var key=lot.key();
    var pin=single.profile(key);
    boolean csv="CSV".equals(pin.at("/source/mode").asText());
    CsvOwnerClient.Proof proof=null;
    if(owner){
      if(!csv || single.runs==null)throw LotHead.denied();
      proof=single.runs.confirmGroup(lot.lot(),authorize);
    }else if(csv && CsvRunAuthority.ownerProfile(db,key.tenant(),key.source(),key.ref()))throw LotHead.denied();
    var known=receipt(key,g,headers.hash(),"");
    if(known.response()!=null)return known.response();
    var declared=known.declared();
    if(!lot.admits(declared.exclusive()))throw closed(lot);
    var accepted=new ArrayList<Accepted>();
    var rejected=new ArrayList<Rejected>();
    verify(g,declared,lot,pin,csv,accepted,rejected);
    final var grant=proof;
    try{
      return write(status->store(status,g,declared,lot,pin,csv,grant,authorize,accepted,rejected,bytes,headers.hash()));
    }catch(Refused refused){
      // The evidence of a conflict needs the exclusive lock, hence a new transaction from the start.
      if(!csv && CONFLICT.equals(refused.code))write(()->{
        ApiQuarantineService.lockSource(db,key.tenant(),key.source());
        single.profile(key);
        return single.conflict(key.id(),JSON.createObjectNode().put("itemsHash",g.itemsHash()));
      });
      throw refused;
    }
  }

  private Receipt receipt(LotIntake.Scope key,Group g,String requestHash,String lock){
    return db.sql("""
        select elements,first_row,last_row,mode,response::text,request_hash from ouf_udp.lot_group where candidate_id=:id and items_hash=:h\s"""+lock)
        .param("id",key.id()).param("h",g.itemsHash()).query((rs,n)->{
          String response=rs.getString(5);
          if(response!=null && rs.getString(6)!=null && !requestHash.equals(rs.getString(6)))throw conflict();
          return new Receipt(new Declared(g.itemsHash(),rs.getInt(1),rs.getLong(2),rs.getLong(3),"EXCLUSIVE".equals(rs.getString(4))),
              response==null?null:((ObjectNode)read(response)).put("duplicate",true));
        }).optional().orElseThrow(()->new Refused(409,"UDP_LOT_GROUP_UNKNOWN"));
  }

  private record Attested(String hash,String group){}

  // The approved rows are two parallel JSON lists. Cut the interval inside the database, and pair it here: joining
  // two expanded lists by position compares every row of the file with every row of the group.
  private Map<Long,Attested> attested(String ref,Declared d){
    return db.sql("""
        select jsonb_path_query_array(x.row_hashes,'$[$a to $z]',i.range)::text,
          jsonb_path_query_array(a.capabilities->'rowGroups','$[$a to $z]',i.range)::text
        from (select attestation_ref,jsonb_build_object('a',cast(:first as bigint),'z',cast(:last as bigint)) as range
          from ouf_udp.lot_installation where bundle_ref=:r) i
        join ouf_udp.lot_asset x using(attestation_ref) join ouf_udp.lot_attestation a using(attestation_ref)
        """).param("r",ref).param("first",d.first()).param("last",d.last()).query((rs,n)->{
          var hashes=read(rs.getString(1));
          var groups=read(rs.getString(2));
          var rows=new HashMap<Long,Attested>();
          for(int at=0;at<Math.min(hashes.size(),groups.size());at++)
            rows.put(d.first()+at,new Attested(hashes.get(at).textValue(),groups.get(at).textValue()));
          return rows;
        }).optional().orElseGet(HashMap::new);
  }

  // Same checks as a single delivery, minus those of the manifest. No lock and no transaction.
  private void verify(Group g,Declared declared,Stored lot,JsonNode pin,boolean csv,List<Accepted> accepted,List<Rejected> rejected){
    var key=lot.key();
    var attested=csv?attested(key.ref(),declared):Map.<Long,Attested>of();
    var originals=new HashMap<Integer,Original>();
    parts(key.id(),g.rows().values().stream().map(Row::part).distinct().toList()).forEach(o->originals.put(o.part(),o));
    var elements=rebuild(g,declared,lot.common(),originals,csv?n->{
      var row=attested.get(n);
      return row==null?null:row.hash();
    }:null);
    var raws=new HashMap<Integer,LakeCatalogRepository.LakeObject>();
    var pins=new LotPins(pin);
    var identities=new LotOccurrence.Rows(lot.lot(),pin);
    boolean technical=pins.local,controlled=pins.controlled;
    if(controlled)codelistRecovery.prepare(pin,null);
    var readers=contract.readers(pin);
    var columns=technical?single.technicalPins(key,lot.lot(),JSON.createObjectNode().set("contractRefs",lot.common().get("contractRefs"))):null;
    var labels=expectedLabels(pin,pins.columns && !pin.path("nodes").isEmpty()?CsvColumnAccess.classification(pin):null);
    var fields=pin.path("include");
    for(var element:elements){
      var p=element.payload();
      try{
        var message=JSON.createObjectNode().put("contract","ouf.lot-handoff.v1");
        message.set("lot",lot.lot());
        message.set("item",element.item());
        message.set("payload",p);
        contract.delivery(message);
        // The canonical text writes this character only so.
        if(element.payloadText().contains("\\u0000"))storable(p);
        var at=LotOccurrence.parse(p);
        if(technical)LotOccurrence.rowPin(pins,at.key(identities.of(at)).equals(p.path("sourceIdentity").path("sourceObjectId").textValue()));
        LotContract.payload(pins,p,labels,true);
        if(p.has("apiObservation"))evidence.validateApiEnvelope(LotIntake.map(p));
        else if(p.has(RowPropertyProvenance.KEY))check(!RowPropertyProvenance.read(LotIntake.map(p)).isEmpty());
        var proof=LotOccurrence.verify(pins,identities,lot.lot(),p,element.record(),
            raws.computeIfAbsent(element.row().part(),n->lake.get(originals.get(n).lake())));
        if(controlled)CodelistPendingService.verify(pins,p,proof.properties(),readers);
        if(csv){
          LotOccurrence.rowPin(pins,at.group().equals(attested.get(at.ordinal()).group()));
          check(!p.has("apiObservation") && element.record().size()==fields.size());
          if(technical){
            check(columns.isObject() && columns.size()==fields.size());
            LotGraph.verifyProjection(pin,lot.lot(),p,element.record(),columns,readers);
          }
          check(element.key().equals("handoff:"+proof.key().substring(7)));
        }else check(element.key().equals(element.handoff()));
        accepted.add(Accepted.of(element,proof,key,declared.exclusive()));
      }catch(CodelistV2.Unsupported unsupported){
        throw unsupported; // This version of the service, not the element.
      }catch(IllegalArgumentException | FrozenContractValidator.ContractViolation invalid){
        rejected.add(Rejected.of(element,code(invalid)));
      }catch(ResponseStatusException refused){
        if(refused.getStatusCode().value()!=422)throw refused;
        rejected.add(Rejected.of(element,code(refused)));
      }
    }
  }

  // Messages can contain values of the source. Keep only our own codes.
  private static String code(RuntimeException failure){
    String message=failure instanceof ResponseStatusException status?status.getReason():failure.getMessage();
    return message!=null && message.matches("[A-Z][A-Z0-9_]{1,80}")?message:"UDP_LOT_INVALID";
  }

  // PostgreSQL refuses this character in jsonb, and would refuse the whole group for one element.
  private static void storable(JsonNode node){
    check(!node.isTextual() || node.textValue().indexOf('\0')<0);
    node.fieldNames().forEachRemaining(name->check(name.indexOf('\0')<0));
    node.forEach(LotGroupIntake::storable);
  }

  private JsonNode store(TransactionStatus status,Group g,Declared declared,Stored read,JsonNode pin,boolean csv,CsvOwnerClient.Proof proof,Runnable authorize,
                         List<Accepted> verified,List<Rejected> refused,long bytes,String requestHash){
    var key=read.key();
    if(declared.exclusive())ApiQuarantineService.lockSource(db,key.tenant(),key.source());
    else ApiQuarantineService.shareSource(db,key.tenant(),key.source());
    if(proof!=null)single.runs.client.protectCommit(proof,authorize);
    // The promotion worker stops a revoked lot without the source lock: this row lock makes it wait.
    var lot=header(key.id(),declared.exclusive()?"for update":"for share").orElseThrow();
    check(pin.equals(single.profile(key)));
    if(csv){
      single.head.csvInstalled(key.tenant(),key.source(),key.ref(),null,null);
      if(proof!=null)single.runs.verifyGroup(proof,lot.lot());
    }else if(!declared.exclusive() && LotHead.isPeriodic(db,key.tenant(),key.source(),key.ref()))single.periodicHead(key,lot.lot());
    var known=receipt(key,g,requestHash,"for update");
    if(known.response()!=null)return known.response();
    if(!known.declared().equals(declared) || !read.common().equals(lot.common()))throw conflict();
    if(!lot.admits(declared.exclusive()))throw closed(lot);

    var accepted=new ArrayList<Accepted>();
    var rejected=new ArrayList<>(refused);
    var withdrawn=new ArrayList<String>();
    String epoch=declared.exclusive()?ApiQuarantineService.currentEpoch(db,key.tenant(),key.source()):null;
    for(var a:verified){
      try{
        if(declared.exclusive()){
          LotIntake.verifyWithdrawal(a.payload(),epoch);
          withdrawn.add(a.handoff());
        }
        accepted.add(a);
      }catch(IllegalArgumentException invalid){rejected.add(a.rejected(code(invalid)));}
    }
    rows(status,key,g);
    deliveries(status,key,accepted);
    if(!rejected.isEmpty())rejections(key,rejected);
    if(!withdrawn.isEmpty())single.withdraw(key,lot.lot(),withdrawn);
    var receipt=UUID.randomUUID();
    var response=groupReceipt(receipt,g.itemsHash(),accepted.size(),rejected);
    db.sql("""
        update ouf_udp.lot_group set state='RECEIVED',request_hash=:requestHash,receipt=:receipt,received=:n,bytes=:bytes,rules=:rules,response=cast(:response as jsonb)
        where candidate_id=:id and items_hash=:h
        """).param("requestHash",requestHash).param("receipt",receipt).param("n",accepted.size()).param("bytes",bytes).param("rules",RULES)
        .param("response",response.toString()).param("id",key.id()).param("h",g.itemsHash()).update();
    return response;
  }

  static final String QUARANTINE="ouf.lot-quarantine.v1";
  static ObjectNode groupReceipt(UUID receipt,String itemsHash,int received,List<Rejected> rejected){
    var response=JSON.createObjectNode().put("receiptRef",receipt.toString()).put("itemsHash",itemsHash)
        .put("received",received).put("duplicate",false);
    var list=response.putArray("rejected");
    if(!rejected.isEmpty())response.put("rejectionPolicy",QUARANTINE);
    rejected.forEach(r->list.addObject().put("handoffId",r.handoff()).put("row",r.ordinal()).put("code",r.code()));
    return response;
  }

  // "On conflict" looks every key up before writing it, which costs as much as the write. A group normally meets nothing:
  // the first attempt relies on the unique indexes alone. If one of them objects, the same rows go in the careful way.
  private int insert(TransactionStatus status,String sql,UnaryOperator<JdbcClient.StatementSpec> values){
    var before=status.createSavepoint();
    try{
      int written=values.apply(db.sql(sql)).update();
      status.releaseSavepoint(before);
      return written;
    }catch(org.springframework.dao.DuplicateKeyException present){
      status.rollbackToSavepoint(before);
      status.releaseSavepoint(before);
      return values.apply(db.sql(sql+" on conflict do nothing")).update();
    }
  }

  // Two groups may share a row or an element. A fixed order excludes a deadlock, and what was already
  // there must be equal: "do nothing" alone would hide a different content.
  private void rows(TransactionStatus status,LotIntake.Scope key,Group g){
    var rows=List.copyOf(g.rows().values());
    var ordinals=rows.stream().map(Row::ordinal).toArray(Long[]::new);
    var parts=rows.stream().map(Row::part).toArray(Integer[]::new);
    var groups=rows.stream().map(Row::group).toArray(String[]::new);
    var hashes=rows.stream().map(Row::hash).toArray(String[]::new);
    int written=insert(status,"""
        insert into ouf_udp.lot_row(candidate_id,ordinal,part,group_id,byte_from,byte_to,record_hash,record)
        select :id,x.* from unnest(cast(:n as bigint[]),cast(:part as integer[]),cast(:g as text[]),cast(:a as bigint[]),
          cast(:z as bigint[]),cast(:h as text[]),cast(:record as text[])) as x(n,part,g,a,z,h,record) order by x.n
        """,sql->sql.param("id",key.id()).param("n",ordinals).param("part",parts).param("g",groups)
        .param("a",rows.stream().map(Row::from).toArray(Long[]::new)).param("z",rows.stream().map(Row::until).toArray(Long[]::new))
        .param("h",hashes).param("record",rows.stream().map(Row::text).toArray(String[]::new)));
    if(written<rows.size() && db.sql("""
        select count(*) from unnest(cast(:n as bigint[]),cast(:part as integer[]),cast(:g as text[]),cast(:h as text[])) as x(n,part,g,h)
        join ouf_udp.lot_row r on r.candidate_id=:id and r.ordinal=x.n and r.part=x.part and r.group_id=x.g and r.record_hash=x.h
        """).param("n",ordinals).param("part",parts).param("g",groups).param("h",hashes).param("id",key.id())
        .query(Integer.class).single()<rows.size())throw conflict();
  }

  private void deliveries(TransactionStatus status,LotIntake.Scope key,List<Accepted> accepted){
    if(accepted.isEmpty())return;
    accepted.sort(Comparator.comparing(Accepted::handoff));
    var handoffs=accepted.stream().map(Accepted::handoff).toArray(String[]::new);
    var items=accepted.stream().map(Accepted::itemText).toArray(String[]::new);
    var occurrences=accepted.stream().map(a->a.proof().key()).toArray(String[]::new);
    var keys=accepted.stream().map(Accepted::key).toArray(String[]::new);
    var ordinals=accepted.stream().map(Accepted::ordinal).toArray(Long[]::new);
    // The other route owns these identities, or this lot has already refused them.
    if(db.sql("""
        select exists(select from ouf_udp.handoff_intake where handoff_id=any(:h))
          or exists(select from ouf_udp.lot_rejection where candidate_id=:id and handoff_id=any(:h))
        """).param("h",handoffs).param("id",key.id()).query(Boolean.class).single())throw conflict();
    int written=insert(status,"""
        insert into ouf_udp.lot_delivery(handoff_id,candidate_id,receipt,item,payload,raw_id,idempotency_key,key_digest,row_ref,
          occurrence_key,root_id,row_ordinal,source_clock)
        select x.h,:id,gen_random_uuid(),cast(x.item as jsonb),cast(x.payload as jsonb),x.raw,x.k,x.digest,x.row,x.occ,x.root,x.n,x.clock
        from unnest(cast(:h as text[]),cast(:item as text[]),cast(:payload as text[]),cast(cast(:raw as text[]) as uuid[]),cast(:k as text[]),
          cast(:digest as text[]),cast(:row as text[]),cast(:occ as text[]),cast(:root as text[]),cast(:n as bigint[]),cast(:clock as text[]))
          as x(h,item,payload,raw,k,digest,row,occ,root,n,clock)
        order by x.h collate "C"
        """,sql->sql.param("h",handoffs).param("id",key.id()).param("item",items)
        .param("payload",accepted.stream().map(Accepted::payloadText).toArray(String[]::new))
        .param("raw",accepted.stream().map(Accepted::raw).toArray(String[]::new))
        .param("k",keys).param("digest",accepted.stream().map(Accepted::digest).toArray(String[]::new))
        .param("row",accepted.stream().map(a->a.proof().row()).toArray(String[]::new)).param("occ",occurrences)
        .param("clock",accepted.stream().map(a->a.proof().clock()).toArray(String[]::new))
        .param("root",accepted.stream().map(a->a.proof().root()).toArray(String[]::new)).param("n",ordinals));
    // The item carries the payload hash, hence the whole content.
    if(written<accepted.size() && db.sql("""
        select count(*) from unnest(cast(:h as text[]),cast(:item as text[]),cast(:occ as text[]),cast(:k as text[]),cast(:n as bigint[]))
          as x(h,item,occ,k,n)
        join ouf_udp.lot_delivery d on d.handoff_id=x.h and d.candidate_id=:id and d.item=cast(x.item as jsonb)
          and d.occurrence_key=x.occ and d.idempotency_key=x.k and d.row_ordinal=x.n
        """).param("h",handoffs).param("item",items).param("occ",occurrences).param("k",keys).param("n",ordinals)
        .param("id",key.id()).query(Integer.class).single()<accepted.size())throw conflict();
  }

  private void rejections(LotIntake.Scope key,List<Rejected> rejected){
    rejected.sort(Comparator.comparing(Rejected::handoff));
    var handoffs=rejected.stream().map(Rejected::handoff).toArray(String[]::new);
    if(db.sql("select exists(select from ouf_udp.lot_delivery where candidate_id=:id and handoff_id=any(:h))")
        .param("id",key.id()).param("h",handoffs).query(Boolean.class).single())throw conflict();
    int written=db.sql("""
        insert into ouf_udp.lot_rejection(candidate_id,handoff_id,ordinal,item,code)
        select :id,x.h,x.n,cast(x.item as jsonb),x.code from unnest(cast(:h as text[]),cast(:n as bigint[]),cast(:item as text[]),
          cast(:code as text[])) as x(h,n,item,code) order by x.h collate "C"
        on conflict do nothing
        """).param("id",key.id()).param("h",handoffs)
        .param("n",rejected.stream().map(Rejected::ordinal).toArray(Long[]::new))
        .param("item",rejected.stream().map(Rejected::itemText).toArray(String[]::new))
        .param("code",rejected.stream().map(Rejected::code).toArray(String[]::new)).update();
    if(written<rejected.size() && db.sql("""
        select count(*) from unnest(cast(:h as text[]),cast(:n as bigint[]),cast(:item as text[]),cast(:code as text[]))
          as x(h,n,item,code) join ouf_udp.lot_rejection q on q.candidate_id=:id and q.handoff_id=x.h
            and q.ordinal=x.n and q.item=cast(x.item as jsonb) and q.code=x.code
        """).param("id",key.id()).param("h",handoffs)
        .param("n",rejected.stream().map(Rejected::ordinal).toArray(Long[]::new))
        .param("item",rejected.stream().map(Rejected::itemText).toArray(String[]::new))
        .param("code",rejected.stream().map(Rejected::code).toArray(String[]::new))
        .query(Integer.class).single()!=rejected.size())throw conflict();
  }
}
