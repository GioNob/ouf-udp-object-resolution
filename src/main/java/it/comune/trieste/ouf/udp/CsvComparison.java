package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.function.Supplier;
import org.springframework.beans.factory.annotation.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** Private comparison journal. A decision and a comparison are not traffic or publication authority. */
@Component
@ConditionalOnProperty(name={"ouf.udp.deferred-visibility.enabled","ouf.udp.csv-version.enabled"},havingValue="true")
final class CsvComparison {
  static final int MIB=1<<20;
  static final class Refusal extends RuntimeException { Refusal(String code){super(code);} }
  static final class Wait extends RuntimeException {
    final long seconds;
    Wait(long seconds){this.seconds=Math.max(1,seconds);}
  }
  static final class Revoked extends RuntimeException {
    Revoked(String code){
      super(code);
      require(Set.of("CSV_WITHDRAWN","CSV_CANCELLED","CSV_AUTHORITY").contains(code),"CSV_AUTHORITY");
    }
  }
  static void require(boolean ok,String code){if(!ok)throw new Refusal(code);}

  /** Local, current owner checks only. Throw Revoked for definitive loss on this practice,
   * Refusal for an unrelated caller, Wait for missing evidence. Return the locked visibility base. */
  interface Access { JsonNode check(String operation,JsonNode start,JsonNode evidence); }
  record Publication(UUID generation,UUID lot,String outcomeHash){}
  record Resolved(int ordinal,UUID role,UUID id,String canonical){
    @Override public String toString(){return "Resolved[ordinal="+ordinal+"]";}
  }
  private record Job(UUID ref,long source,JsonNode start,Instant opened,Instant expires,String state,
                     ObjectNode result,JsonNode finish,long seq){
    boolean receiving(){return state.equals("RECEIVING");}
    boolean applied(){return state.equals("APPLIED");}
    boolean terminal(){return Set.of("STALE","BLOCKED","EXPIRED").contains(state);}
    UUID base(){return start.has("baseGenerationRef")?UUID.fromString(str(start,"baseGenerationRef")):null;}
    ObjectNode header(String status){
      return JSON.createObjectNode().put("comparisonRef",ref.toString()).put("state",status)
          .put("openedAt",opened.toString()).put("expiresAt",expires.toString());
    }
  }
  private final JdbcTemplate db;
  private final TransactionTemplate tx;
  private final Supplier<Instant> clock;
  private final Supplier<UUID> random;
  private final CsvVersionSql sql;
  private final int limit;
  private final Map<String,SchemaRules> rules=new HashMap<>();

  @Autowired CsvComparison(JdbcTemplate db,TransactionTemplate tx,FrozenContractValidator validator,
      @Value("${ouf.udp.deferred-visibility.csv-max-rows:10000}") int limit) throws IOException {
    this(db,tx,validator,Instant::now,UUID::randomUUID,limit);
  }

  CsvComparison(JdbcTemplate db,TransactionTemplate tx,FrozenContractValidator validator,
                Supplier<Instant> clock,Supplier<UUID> random,int limit) throws IOException {
    this.db=db;
    this.tx=tx;
    this.clock=clock;
    this.random=random;
    this.limit=Math.min(146800,limit);
    sql=new CsvVersionSql(db);
    try(var in=getClass().getResourceAsStream("/ouf.csv-version.v1.schema.json")){
      var doc=JSON.readTree(Objects.requireNonNull(in));
      for(String name:List.of("start","group","finish","lookup","differences","lists","resume","asset","visibilityBase","hash"))
        rules.put(name,validator.fragment(doc,name));
    }
  }

  private static final class Asset {
    static final SchemaRules RULE=load();
    private static SchemaRules load(){
      try(var in=CsvComparison.class.getResourceAsStream("/ouf.csv-version.v1.schema.json")){
        return new FrozenContractValidator(JSON).fragment(JSON.readTree(Objects.requireNonNull(in)),"asset");
      }catch(IOException failure){throw new IllegalStateException("UDP_CSV_VERSION_SCHEMA");}
    }
  }

  static void asset(JsonNode value){
    try{Asset.RULE.validate(value);}
    catch(FrozenContractValidator.ContractViolation invalid){throw new Refusal("CSV_DRIFT");}
  }

  static void accepted(JsonNode result){
    if(result.has("code"))throw new Refusal(str(result,"code"));
  }

  JsonNode list(JsonNode asset,boolean hashes){
    UUID ref=UUID.fromString(asset.at("/version/comparisonRef").textValue());
    var list=JSON.createArrayNode();
    db.query("select "+(hashes?"row_hash":"label")+" from ouf_udp.csv_input where ref=? order by pos",
        (org.springframework.jdbc.core.RowCallbackHandler)r->list.add(r.getString(1)),ref);
    require(list.size()==asset.path("rows").intValue()
        && hash(list).equals(str(asset,hashes?"rowHashesHash":"rowGroupsHash")),"CSV_HASH");
    return list;
  }

  void shape(String op,JsonNode body){
    require(rules.containsKey(op),"ROW_ARGUMENTS");
    try{rules.get(op).validate(body);}
    catch(FrozenContractValidator.ContractViolation invalid){throw new Refusal("ROW_ARGUMENTS");}
  }
  static int bytes(JsonNode value){return value.toString().getBytes(StandardCharsets.UTF_8).length;}

  JsonNode call(String op,JsonNode body,Access access){
    require(Set.of("start","group","resume","finish","lookup","differences","lists").contains(op),"ROW_ARGUMENTS");
    shape(op,body);
    require(bytes(body)<=("start".equals(op)?2*MIB:MIB),"UDP_LOT_TOO_LARGE");
    return tx.execute(status->{
      boolean opening=op.equals("start");
      UUID ref=opening?open(body,access):UUID.fromString(str(body,"comparisonRef"));
      var j=lock(ref);
      try{
        access.check(op,j.start,op.equals("finish")?body:null);
        var stopped=guard(j);
        if(stopped!=null)return stopped;
        if(opening){
          require(j.start.equals(body),"CSV_DRIFT");
          if(j.receiving() && !current(j))return stale(j);
        }
        boolean differences=op.equals("differences");
        if(differences)require(current(j),"CSV_BASE_CHANGED");
        JsonNode answer=switch(op){
          case "group" -> group(j,body);
          case "finish" -> finish(j,body,access);
          case "differences","lists" -> page(j,op,body);
          default -> j.receiving()?progress(j,body.path("after").asInt()):j.result;
        };
        access.check(op,j.start,answer);
        if(differences){
          require(current(j),"CSV_BASE_CHANGED");
          require(clock.get().isBefore(j.expires),"CSV_EXPIRED");
        }
        return answer;
      }catch(Revoked revoked){return block(j,revoked.getMessage());}
      catch(Refusal failure){
        if(failure.getMessage().equals("CSV_COMPARISON") && j.receiving())return block(j,"CSV_COMPARISON");
        throw failure;
      }
    });
  }

  private UUID open(JsonNode start,Access access){
    require(start.get("rows").asInt()<=limit,"UDP_LOT_TOO_LARGE");
    String tenant=str(start,"tenant"),source=str(start,"sourceId");
    UUID practice=UUID.fromString(str(start,"practiceRef"));
    long revision=start.get("revision").asLong();
    var found=db.query("""
        select ref from ouf_udp.csv_comparison j join ouf_udp.csv_source s on j.source=s.id
        where s.tenant=? and s.source_id=? and j.practice=? and j.revision=?
        """,(r,n)->r.getObject(1,UUID.class),tenant,source,practice,revision);
    if(!found.isEmpty())return found.getFirst();
    access.check("start",start,null);
    new CsvIdentities(start);
    db.update("insert into ouf_udp.csv_source(tenant,source_id) values(?,?) on conflict do nothing",tenant,source);
    long key=db.queryForObject("select id from ouf_udp.csv_source where tenant=? and source_id=?",Long.class,tenant,source);
    var now=clock.get().truncatedTo(ChronoUnit.MICROS);
    db.update("""
        insert into ouf_udp.csv_comparison(ref,source,practice,revision,request,opened,expires,state,seq)
        values(?,?,?,?,?,?,?,'RECEIVING',?) on conflict(source,practice,revision) do nothing
        """,random.get(),key,practice,revision,canonicalText(start),now.atOffset(ZoneOffset.UTC),
        now.plus(7,ChronoUnit.DAYS).atOffset(ZoneOffset.UTC),start.path("baseSequenceNo").asLong()+1);
    return db.queryForObject("select ref from ouf_udp.csv_comparison where source=? and practice=? and revision=?",
        UUID.class,key,practice,revision);
  }

  // INSTALL and publication already take the lot source lock. Keep the order of call() and resolve().
  void fence(JsonNode asset){
    lock(UUID.fromString(asset.at("/version/comparisonRef").asText()));
  }

  private Job lock(UUID ref){
    var jobs=db.query("select * from ouf_udp.csv_comparison where ref=? for update",(r,n)->
        new Job(ref,r.getLong("source"),read(r.getString("request")),r.getTimestamp("opened").toInstant(),
            r.getTimestamp("expires").toInstant(),r.getString("state"),
            r.getString("result")==null?null:(ObjectNode)read(r.getString("result")),
            r.getString("finish")==null?null:read(r.getString("finish")),r.getLong("seq")),ref);
    require(!jobs.isEmpty(),"CSV_REF");
    return jobs.getFirst();
  }

  /** Source fence, including NEW. The publication callback must use this same transaction. */
  private boolean current(Job j){
    var head=db.queryForObject("select head from ouf_udp.csv_source where id=? for no key update",UUID.class,j.source);
    if(!Objects.equals(head,j.base()))return false;
    var plan=new CsvIdentities(j.start);
    if(head==null){plan.continuity(null);return true;}
    return Boolean.TRUE.equals(db.queryForObject("""
        select * from ouf_udp.csv_comparison where source=? and generation=? and state='APPLIED'
        """,(r,n)->{
      var old=read(r.getString("request"));
      var s=j.start;
      var d=s.get("destination");
      var c=s.get("continuity");
      if(s.path("baseSequenceNo").asLong()!=r.getLong("seq") || !r.getString("outcome").equals(str(s,"baseOutcomeHash"))
          || !r.getString("publication").equals(str(d,"basePublicationRef"))
          || !str(old,"practiceRef").equals(str(d,"basePracticeRef")))return false;
      for(String k:List.of("tenant","sourceId","typeCode","partitionKey"))require(s.get(k).equals(old.get(k)),"CSV_DRIFT");
      for(String k:List.of("tenant","sourceId","baseOutcomeHash"))require(s.get(k).equals(c.get(k)),"CSV_DRIFT");
      for(String k:List.of("basePublicationRef","basePracticeRef","sourceId"))require(d.get(k).equals(c.get(k)),"CSV_DRIFT");
      for(String k:List.of("planHash","identityPlanHash"))require(old.get(k).equals(c.get(k)),"CSV_DRIFT");
      require(str(c,"decisionId").equals(r.getString("decision")),"CSV_DRIFT");
      plan.continuity(old);
      return true;
    },j.source,head));
  }

  private JsonNode guard(Job j){
    if(j.terminal())return j.result;
    if(!j.applied() && !clock.get().isBefore(j.expires))return stop(j,"EXPIRED","CSV_EXPIRED");
    return null;
  }
  private JsonNode block(Job j,String code){
    if(j.applied() || j.terminal())throw new Refusal(code);
    return stop(j,"BLOCKED",code);
  }
  private JsonNode stale(Job j){return stop(j,"STALE","CSV_BASE_CHANGED");}
  private JsonNode stop(Job j,String state,String code){
    var result=JSON.createObjectNode().put("state",state).put("comparisonRef",j.ref.toString()).put("code",code);
    db.update("update ouf_udp.csv_comparison set state=?,result=?::jsonb where ref=?",state,result.toString(),j.ref);
    db.update("delete from ouf_udp.csv_slot where ref=?",j.ref);
    return result;
  }

  private JsonNode progress(Job j,int after){
    var out=j.header("RECEIVING");
    var items=out.putArray("received");
    var pairs=db.query("""
        select num,items_hash from ouf_udp.csv_batch where ref=? and num>? order by num limit 1001
        """,(r,n)->JSON.createObjectNode().put("groupNo",r.getInt(1)).put("itemsHash",r.getString(2)),j.ref,after);
    pairs.stream().limit(1000).forEach(items::add);
    return out.put("more",pairs.size()>1000);
  }
  private JsonNode group(Job j,JsonNode body){
    int number=body.get("groupNo").asInt();
    var previous=db.query("select body from ouf_udp.csv_batch where ref=? and num=?",
        (r,n)->r.getString(1),j.ref,number);
    if(previous.isEmpty()){
      require(j.receiving() && number<=j.start.get("rows").asInt(),"CSV_GROUP_CONFLICT");
      sql.receive(j.ref,body,new CsvIdentities(j.start).inspect(body,random));
    }else require(canonicalText(body).equals(previous.getFirst()),"CSV_GROUP_CONFLICT");
    return j.receiving()?progress(j,0):j.result;
  }
  private JsonNode finish(Job j,JsonNode body,Access access){
    if(!j.receiving()){
      require(body.equals(j.finish),"CSV_DRIFT");
      return j.result;
    }
    sql.verify(j.ref,j.start,body);
    if(!current(j))return stale(j);
    var visibility=access.check("finish",j.start,null);
    if(j.base()!=null)shape("visibilityBase",visibility);
    else require(visibility!=null && visibility.isNull(),"CSV_VISIBILITY");
    sql.effects(j.ref,j.source,j.base(),j.start.get("confirmUncertainCessations").asBoolean());
    ObjectNode result=j.header("READY").setAll(sql.summary(j.ref));
    result.set("visibilityBase",visibility);
    var signed=result.deepCopy();
    signed.remove("state");
    signed.set("start",j.start);
    signed.set("groupsHash",body.get("groupsHash"));
    result.put("comparisonHash",hash(signed));
    if(!clock.get().isBefore(j.expires))return stop(j,"EXPIRED","CSV_EXPIRED");
    db.update("""
        update ouf_udp.csv_comparison set state='READY',result=?::jsonb,frozen=?::jsonb,finish=?::jsonb where ref=?
        """,result.toString(),result.toString(),body.toString(),j.ref);
    return result;
  }

  private JsonNode page(Job j,String op,JsonNode query){
    require(!j.receiving(),"CSV_INCOMPLETE");
    require(query.get("comparisonHash").equals(j.result.get("comparisonHash")),
        op.equals("differences")?"CSV_REF":"CSV_COMPARISON");
    var out=JSON.createObjectNode().put("comparisonRef",j.ref.toString())
        .put("comparisonHash",str(j.result,"comparisonHash"));
    if(op.equals("lists")){
      int num=query.get("groupNo").asInt();
      var group=db.query("select body from ouf_udp.csv_batch where ref=? and num=?",
          (r,n)->read(r.getString(1)),j.ref,num);
      require(!group.isEmpty(),"CSV_REF");
      var body=group.getFirst();
      for(String k:List.of("groupNo","firstRow","lastRow"))out.set(k,body.get(k));
      var items=out.putArray("items");
      for(var row:body.get("items")){
        var entry=items.addObject();
        for(String k:List.of("ordinal","rowHash","group"))entry.set(k,row.get(k));
      }
      out.put("itemsHash",hash(items));
    }else{
      long offset=query.get("offset").asLong();
      int count=query.get("limit").asInt();
      sql.differences(j.ref,offset,count,out);
    }
    require(bytes(out)<=MIB,"UDP_LOT_TOO_LARGE");
    return out;
  }

  private static void same(JsonNode a,JsonNode b,String... names){
    for(String name:names)require(a.has(name) && a.get(name).equals(b.get(name)),"CSV_DRIFT");
  }
  private void candidate(Job j,JsonNode candidate,JsonNode asset){
    var v=asset.get("version");
    var mapping=candidate.path("mapping");
    same(j.start,mapping.path("scope"),"tenant","sourceId","typeCode");
    same(j.start,mapping.at("/model/binding"),"basisHash","profileHash","planHash");
    require(str(j.start,"practiceRef").equals(str(mapping,"onboardingVersionId"))
        && j.start.get("revision").equals(mapping.at("/model/revision")),"CSV_DRIFT");
    same(j.start,asset,"rows","fileHash","unitProfileRef","rowHashesHash","rowGroupsHash");
    same(j.finish,asset,"groupsHash","groupCount");
    same(j.start,v,"identityPlan","identityPlanHash","confirmUncertainCessations");
    same(j.result,v,"comparisonRef","comparisonHash");
    same(j.start.get("destination"),v,"mode");
    var c=j.result.get("counts");
    require(c.get("represented").asInt()>0,"CSV_ALL_ROWS_QUARANTINED");
    for(String name:List.of("new","recognized","returned","kept","ceased","heldRows"))
      require(c.get(name).equals(v.get("confirmedCounts").get(name)),"CSV_COUNTS");
    if(j.base()!=null){
      same(j.start.get("destination"),v,"basePracticeRef","basePublicationRef","sourceId");
      same(j.start,v,"baseSequenceNo","baseOutcomeHash","baseGenerationRef");
      same(j.result,v,"visibilityBase");
      require(!v.get("confirmUncertainCessations").asBoolean() || j.result.get("uncertain").asInt()>0,"CSV_UNCERTAIN");
      require(v.get("confirmReplacement").asBoolean()==(c.get("recognized").asInt()==0 && c.get("ceased").asInt()>0),
          "CSV_REPLACEMENT_CONFIRMATION");
    }
  }

  /** CHECK validates the frozen inputs without taking the candidate reservation. */
  JsonNode checkCandidate(JsonNode candidate,String candidateHash,Access access){
    return inspect(candidate,candidate.path("asset"),candidateHash,access,false);
  }

  /** Called with the original CHECK and the independently read installation asset. */
  JsonNode bind(JsonNode candidate,JsonNode installed,String candidateHash,Access access){
    return inspect(candidate,installed,candidateHash,access,true);
  }
  private JsonNode inspect(JsonNode candidate,JsonNode installed,String candidateHash,Access access,boolean bind){
    shape("asset",installed);
    require(installed.equals(candidate.path("asset")) && hash(candidate).equals(candidateHash),"CSV_DRIFT");
    String operation=bind?"bind":"check";
    var ref=UUID.fromString(installed.at("/version/comparisonRef").asText());
    return tx.execute(status->{
      var j=lock(ref);
      try{
        access.check(operation,j.start,candidate);
        var stopped=guard(j);
        if(stopped!=null)return stopped;
        require(!j.receiving(),"CSV_INCOMPLETE");
        candidate(j,candidate,installed);
        if(!j.state.equals("READY")){
          require(candidateHash.equals(str(j.result,"candidateHash")),"CSV_DRIFT");
          return j.result;
        }
        if(!current(j))return stale(j);
        sql.verify(j.ref,j.start,j.finish);
        same(j.result,sql.summary(ref),"counts","effectsHash","uncertain");
        if(bind)sql.reserve(ref,j.source);
        access.check(operation,j.start,candidate);
        if(!clock.get().isBefore(j.expires))return stop(j,"EXPIRED","CSV_EXPIRED");
        if(!bind)return j.result;
        var result=j.result.deepCopy().put("state","BOUND").put("candidateHash",candidateHash);
        var decision=UUID.fromString(str(candidate.at("/evidence/thsApproval"),"decisionId"));
        db.update("""
            update ouf_udp.csv_comparison set state='BOUND',candidate=?,publication=?,decision=?,result=?::jsonb where ref=?
            """,candidateHash,str(candidate.at("/mapping/scope"),"bundleRef"),decision,result.toString(),ref);
        return result;
      }catch(Revoked revoked){return block(j,revoked.getMessage());}
    });
  }

  /** Page by file ordinal, including every live role of each selected position. Unresolved references have no UUID. */
  List<Resolved> resolve(UUID ref,String candidateHash,int first,int length,Access access){
    return resolve(ref,candidateHash,first,length,access,false);
  }

  List<Resolved> resolve(UUID ref,String candidateHash,int first,int length,Access access,boolean includeOpen){
    require(first>=0 && first<limit && length>0 && length<=1000,"ROW_ARGUMENTS");
    var result=new ArrayList<Resolved>();
    var stopped=tx.execute(status->{
      var j=lock(ref);
      try{
        access.check("resolve",j.start,j.result);
        var terminal=guard(j);
        if(terminal!=null)return terminal;
        require(j.state.equals("BOUND") && str(j.result,"candidateHash").equals(candidateHash),"CSV_DRIFT");
        if(!current(j))return stale(j);
        result.addAll(db.query("""
            select pos,role_id,object_id,canonical from ouf_udp.csv_slot
            where ref=? and pos>=? and pos<? and (? or object_id is not null) order by pos,depth,role_id
            """,(r,n)->new Resolved(r.getInt(1),r.getObject(2,UUID.class),r.getObject(3,UUID.class),r.getString(4)),ref,first,first+length,includeOpen));
        return null;
      }catch(Revoked revoked){return block(j,revoked.getMessage());}
    });
    if(stopped!=null)throw new Refusal(str(stopped,"code"));
    return List.copyOf(result);
  }

  /** The hook must fence the existing worker, verify delivery and move the lot pointer atomically or throw.
   * Never invoke an external operation in this transaction. */
  JsonNode promote(UUID ref,String candidateHash,Publication pub,Access access,Runnable publishLot){
    shape("hash",JSON.getNodeFactory().textNode(pub.outcomeHash()));
    return tx.execute(status->{
      var j=lock(ref);
      try{
        access.check("promote",j.start,j.result);
        var terminal=guard(j);
        if(terminal!=null)return terminal;
        require((j.applied() || j.state.equals("BOUND")) && candidateHash.equals(str(j.result,"candidateHash")),"CSV_DRIFT");
        if(j.applied()){
          require(db.queryForObject("""
              select exists(select from ouf_udp.csv_comparison where ref=? and generation=? and lot=? and outcome=?)
              """,Boolean.class,ref,pub.generation(),pub.lot(),pub.outcomeHash()),"CSV_DRIFT");
          return j.result;
        }
        if(!current(j))return stale(j);
        sql.verify(j.ref,j.start,j.finish);
        var summary=sql.summary(ref);
        same(j.result,summary,"counts","effectsHash","uncertain");
        access.check("promote",j.start,j.result);
        if(!clock.get().isBefore(j.expires))return stop(j,"EXPIRED","CSV_EXPIRED");
      }catch(Revoked revoked){return block(j,revoked.getMessage());}
      var result=j.result.deepCopy().put("state","APPLIED").put("generationRef",pub.generation().toString());
      require(db.update("""
          update ouf_udp.csv_comparison set state='APPLIED',result=?::jsonb,generation=?,lot=?,outcome=?
          where ref=? and state='BOUND' and candidate=?
          """,result.toString(),pub.generation(),pub.lot(),pub.outcomeHash(),ref,candidateHash)==1,"CSV_DRIFT");
      sql.publish(ref,j.source,j.base(),pub,j.seq);
      require(db.update("update ouf_udp.csv_source set head=? where id=? and head is not distinct from ?",
          pub.generation(),j.source,j.base())==1,"CSV_BASE_CHANGED");
      publishLot.run();
      return result;
    });
  }
}
