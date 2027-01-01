package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

/**
 * Doubtful values put to a person (ouf.codelist-doubts.v1). The state of a doubt is always derived from its live rows:
 * <pre>
 * a live row is asking                      --> OPEN       (new rows, or a changed value, context or entries)
 * every live row answered, links to add     --> DECIDED    (resumed by itself after any fault)
 * every live row answered, nothing to add   --> APPLIED
 * no live row                               --> WITHDRAWN  (corrected, deleted, resolved by the rule, source revoked)
 * </pre>
 * No state is stored, so none can remain behind the data.
 */
@Component
@ConditionalOnProperty(name={"ouf.udp.codelist-doubts.enabled","ouf.udp.codelist-v3-enabled",
    "ouf.udp.deferred-visibility.enabled"},havingValue="true")
final class CodelistDoubts {
  static final String CONTRACT="ouf.codelist-doubts.v1";
  static final String READ="codelist.doubt.read",DECIDE="codelist.doubt.decide",COUNT="codelist.doubt.count";
  static final int PAGE=50;
  private static final int ENTRIES=5,TEXT=512;
  private static final java.time.format.DateTimeFormatter DAY=java.time.format.DateTimeFormatter.ofPattern("dd/MM/uuuu");
  enum State {OPEN,DECIDED,APPLIED,WITHDRAWN}
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final LotContract contract;
  private final java.time.ZoneId zone;
  CodelistDoubts(JdbcClient db,TransactionTemplate tx,LotContract contract,
      @Value("${ouf.udp.codelist-doubts.zone:Europe/Rome}") String zone){
    this.db=db;this.tx=tx;this.contract=contract;this.zone=java.time.ZoneId.of(zone);
  }

  private record DoubtList(UUID id,long size){
    long pages(){return Math.max(1,(size+PAGE-1)/PAGE);}
  }
  /** The column asked about and the ones shown with it, each with its own access label. */
  private record Scope(String source,String access){}
  /** One doubt as this person may see it now. The sample is one of its live rows. */
  private record Card(State state,long rows,Map<String,Object> sample){
    static final Card WITHDRAWN=new Card(State.WITHDRAWN,0,null);
    JsonNode proof(){return LotContract.read((String)sample.get("proof"));}
  }

  static ResponseStatusException problem(HttpStatus status,String code){return new ResponseStatusException(status,code);}

  // A person who may decide sees only what is theirs to decide, so a page can always be approved.
  private final class Access {
    final ServingAuthorizationContext auth;
    final List<String> needed;
    final Map<Scope,Boolean> known=new HashMap<>();
    private SequencedSet<UUID> open;
    Access(ServingAuthorizationContext auth,String capability){
      if(!"HUMAN".equals(auth.principalType()))throw new SecurityException("UDP_REVIEW_HUMAN_REQUIRED");
      auth.require(capability);
      this.auth=auth;
      needed=capability.equals(COUNT)?List.of(COUNT):
          auth.capabilities().contains(DECIDE)?List.of(READ,DECIDE):List.of(READ);
      if(capability.equals(DECIDE))auth.require(READ);
    }
    boolean permits(Scope s){
      return known.computeIfAbsent(s,k->LotContract.read(s.access()).valueStream().allMatch(column->
          column.get(1).isTextual() && needed.stream().allMatch(capability->auth.permits(capability,"codelist-doubt",null,
              column.get(1).textValue(),Map.of("sourceRef",s.source(),"propertyIri",column.get(0).textValue())))));
    }
    /** Every doubt asking now that this person may see, in the order of a new list. One scan for each request. */
    SequencedSet<UUID> open(){
      if(open!=null)return open;
      record Asking(UUID id,long rows,java.time.Instant oldest,boolean permitted){}
      var found=new HashMap<UUID,Asking>();
      db.sql("""
          with g as materialized (
            select doubt_id,source_id,bundle_ref,field,iri,count(*) n,min(opened_at) oldest from ouf_udp.codelist_question
            where tenant_id=:t and asking %s group by 1,2,3,4,5)
          select doubt_id,source_id,access::text,sum(n),min(oldest)
          from g join ouf_udp.codelist_question_access using(bundle_ref,field,iri) group by 1,2,3
          """.formatted(IN_FORCE)).param("t",auth.tenantId()).query((r,i)->found.merge(r.getObject(1,UUID.class),
              new Asking(r.getObject(1,UUID.class),r.getLong(4),r.getTimestamp(5).toInstant(),permits(new Scope(r.getString(2),r.getString(3)))),
              (x,y)->new Asking(x.id(),x.rows()+y.rows(),x.oldest().isBefore(y.oldest())?x.oldest():y.oldest(),
                  x.permitted() && y.permitted()))).list();
      return open=found.values().stream().filter(Asking::permitted)
          .sorted(Comparator.comparingLong(Asking::rows).reversed().thenComparing(Asking::oldest)
              .thenComparing(asking->asking.id().toString()))
          .map(Asking::id).collect(java.util.stream.Collectors.toCollection(LinkedHashSet::new));
    }
  }

  // The rule that offered the entries is no longer installed or authorized: these rows wait for the check against
  // the rule in force, and until then they ask nothing. The other doubts of the page are not concerned.
  private static final String IN_FORCE="""
       and (source_id,field,iri,checked_hash) in (
         select p.source_id,leaf.value->>'field',leaf.value#>>'{target,propertyIri}',leaf.value#>>'{codelist,ruleHash}'
         from ouf_udp.lot_authorized p cross join lateral jsonb_array_elements(p.bundle->'include') leaf
         where p.tenant_id=:t and leaf.value#>>'{codelist,ruleHash}' is not null)
      """;

  private void lockPerson(ServingAuthorizationContext auth){
    db.sql("select pg_advisory_xact_lock(hashtextextended(:k,0))")
        .param("k","codelist-doubts:"+hash(List.of(auth.tenantId(),auth.subject()))).query().singleRow();
  }

  ObjectNode read(ServingAuthorizationContext auth,UUID listId,Long page){
    return tx.execute(status->{
      var access=new Access(auth,READ);
      if(listId!=null){
        var list=owned(auth,listId);
        if(page<1 || page>list.pages())throw problem(HttpStatus.NOT_FOUND,"UDP_DOUBT_LIST_NOT_FOUND");
        return page(access,list,page);
      }
      lockPerson(auth);
      var latest=db.sql("""
          select id,size from ouf_udp.codelist_doubt_list where tenant_id=:t and subject=:u order by created_at desc,id limit 1
          """).param("t",auth.tenantId()).param("u",auth.subject())
          .query((r,i)->new DoubtList(r.getObject(1,UUID.class),r.getLong(2))).optional();
      // An open tab keeps its list. The link of a person who comes back must show also what has arrived since.
      if(latest.isPresent() && arrived(access,latest.get())==0){
        var resumed=resume(access,latest.get());
        if(resumed.isPresent())return page(access,latest.get(),resumed.get());
      }
      var list=photograph(access,latest);
      return page(access,list,1);
    });
  }

  private DoubtList owned(ServingAuthorizationContext auth,UUID id){
    return db.sql("select id,size from ouf_udp.codelist_doubt_list where id=:id and tenant_id=:t and subject=:u")
        .param("id",id).param("t",auth.tenantId()).param("u",auth.subject())
        .query((r,i)->new DoubtList(r.getObject(1,UUID.class),r.getLong(2))).optional()
        .orElseThrow(()->problem(HttpStatus.NOT_FOUND,"UDP_DOUBT_LIST_NOT_FOUND"));
  }

  // First a page never approved, then the first with doubts left open. Nothing open closes the list.
  private Optional<Long> resume(Access access,DoubtList list){
    var items=items(list,1,list.size());
    var approved=new HashSet<>(db.sql("select page from ouf_udp.codelist_doubt_page where list_id=:l")
        .param("l",list.id()).query(Long.class).list());
    Long left=null,unseen=null;
    for(int i=items.size()-1;i>=0;i--){
      long page=i/PAGE+1;
      if(access.open().contains(items.get(i)))left=page;
      if(!approved.contains(page))unseen=page;
    }
    return left==null?Optional.empty():Optional.of(unseen==null?left:unseen);
  }

  private int arrived(Access access,DoubtList list){
    var later=new HashSet<>(access.open());
    items(list,1,list.size()).forEach(later::remove);
    return later.size();
  }

  private DoubtList photograph(Access access,Optional<DoubtList> latest){
    var auth=access.auth;
    var open=access.open();
    if(open.isEmpty() && latest.isPresent() && latest.get().size()==0)return latest.get();
    var list=new DoubtList(UUID.randomUUID(),open.size());
    db.sql("insert into ouf_udp.codelist_doubt_list(id,tenant_id,subject,size) values(:id,:t,:u,:n)")
        .param("id",list.id()).param("t",auth.tenantId()).param("u",auth.subject()).param("n",list.size()).update();
    db.sql("""
        insert into ouf_udp.codelist_doubt_item(list_id,position,doubt_id)
        select :l,ordinality,value::uuid from jsonb_array_elements_text(cast(:ids as jsonb)) with ordinality
        """).param("l",list.id()).param("ids",JSON.valueToTree(open).toString()).update();
    // A finished list keeps no value. Its references are not needed for longer than an open browser tab.
    db.sql("""
        delete from ouf_udp.codelist_doubt_list where tenant_id=:t and subject=:u and id<>:id
          and created_at<clock_timestamp()-interval '90 days'
        """).param("t",auth.tenantId()).param("u",auth.subject()).param("id",list.id()).update();
    return list;
  }

  private List<UUID> items(DoubtList list,long page){return items(list,(page-1)*PAGE+1,page*PAGE);}
  private List<UUID> items(DoubtList list,long from,long to){
    return db.sql("""
        select doubt_id from ouf_udp.codelist_doubt_item where list_id=:l and position between :from and :to order by position
        """).param("l",list.id()).param("from",from).param("to",to).query(UUID.class).list();
  }

  private Map<UUID,Card> cards(Access access,Collection<UUID> doubts){
    var out=new HashMap<UUID,Card>();
    for(var id:doubts)out.put(id,Card.WITHDRAWN);
    if(doubts.isEmpty())return out;
    var denied=new HashSet<UUID>();
    var counts=new HashMap<UUID,long[]>();
    db.sql("""
        with g as materialized (
          select q.doubt_id,q.source_id,q.bundle_ref,q.field,q.iri,count(*) filter(where q.asking) asking,count(*) n,
            count(*) filter(where q.status='OPEN' and d.iri is not null) unlinked
          from (select * from ouf_udp.codelist_question where tenant_id=:t and doubt_id in (:ids) %s) q
            left join ouf_udp.codelist_decision d on d.id=q.decision_id group by 1,2,3,4,5)
        select doubt_id,source_id,access::text,asking,n,unlinked
        from g join ouf_udp.codelist_question_access using(bundle_ref,field,iri)
        """.formatted(IN_FORCE)).param("t",access.auth.tenantId()).param("ids",doubts).query((r,i)->{
          var id=r.getObject(1,UUID.class);
          if(!access.permits(new Scope(r.getString(2),r.getString(3))))denied.add(id);
          var sum=counts.computeIfAbsent(id,k->new long[3]);
          for(int n=0;n<3;n++)sum[n]+=r.getLong(4+n);
          return id;
        }).list();
    counts.keySet().removeAll(denied);
    if(counts.isEmpty())return out;
    for(var row:db.sql("""
        select distinct on(doubt_id) doubt_id,tenant_id,source_id,field,iri,checked_hash,reason,
          context::text context,proof::text proof from ouf_udp.codelist_question
        where tenant_id=:t and doubt_id in (:ids) %s order by doubt_id,asking desc,opened_at,occurrence_id
        """.formatted(IN_FORCE)).param("t",access.auth.tenantId()).param("ids",counts.keySet()).query().listOfRows()){
      var id=(UUID)row.get("doubt_id");
      var sum=counts.get(id);
      var state=sum[0]>0?State.OPEN:sum[2]>0?State.DECIDED:State.APPLIED;
      out.put(id,new Card(state,state==State.OPEN?sum[0]:sum[1],row));
    }
    return out;
  }

  State state(ServingAuthorizationContext auth,UUID doubt){
    return cards(new Access(auth,READ),List.of(doubt)).get(doubt).state();
  }

  private ObjectNode page(Access access,DoubtList list,long page){
    var out=JSON.createObjectNode().put("contract",CONTRACT).put("listId",list.id().toString())
        .put("page",page).put("values",list.size());
    out.put("arrivedLater",arrived(access,list));
    var items=out.putArray("items");
    var ids=items(list,page);
    var cards=cards(access,ids);
    var entries=new HashMap<List<Object>,Offer>();
    for(var id:ids)items.add(item(id,cards.get(id),entries));
    return out;
  }

  private ObjectNode item(UUID id,Card card,Map<List<Object>,Offer> entries){
    var out=JSON.createObjectNode().put("doubtId",id.toString());
    // Without a live and readable row there is nothing left to show.
    if(card.state()==State.WITHDRAWN)return out.put("state","WITHDRAWN");
    var row=card.sample();
    var proof=card.proof();
    String field=(String)row.get("field");
    var offer=entries.computeIfAbsent(List.of(row.get("tenant_id"),row.get("source_id"),field,row.get("iri"),row.get("checked_hash")),
        k->offer(target(db,row)));
    out.put("state",card.state()==State.OPEN?"OPEN":"DECIDED").put("source",text((String)row.get("source_id")))
        .put("column",title(field)).put("value","");
    var context=out.putArray("context");
    for(var cell:LotContract.read((String)row.get("context")).required("originals")){
      String name=str(cell,"field");
      String value=cell.get("original").textValue();
      if(name.equals(field))out.put("value",text(value==null?"":value));
      // A validity date differs from row to row and is not part of the question.
      else if(offer.compared().contains(name))context.addObject().put("column",title(name)).put("value",value==null?null:text(value));
    }
    out.put("rows",card.rows()).put("reason",(String)row.get("reason"));
    var offered=proof.get("alternatives");
    var today=java.time.LocalDate.now(zone);
    out.set("options",offer.reader().entries(index->options(index,offered,today)));
    return out.put("complete",offer.current() && offered.size()<ENTRIES);
  }

  private static String text(String value){
    if(value.codePointCount(0,value.length())<=TEXT)return value;
    return value.substring(0,value.offsetByCodePoints(0,TEXT-1))+"…";
  }
  // API fields are JSON pointers. A person reads the path without its first separator.
  private static String title(String field){
    return text(field.length()>1 && field.startsWith("/")?field.substring(1):field);
  }

  /** The installed and authorized publication whose rule offered these entries. */
  static Map<String,Object> target(JdbcClient db,Map<String,Object> row){
    return db.sql("""
        select p.bundle_ref,p.bundle::text bundle,leaf.value::text leaf from ouf_udp.lot_authorized p
        cross join lateral jsonb_array_elements(p.bundle->'include') leaf
        where p.tenant_id=:t and p.source_id=:s and leaf.value->>'field'=:field
          and leaf.value#>>'{target,propertyIri}'=:iri and leaf.value#>>'{codelist,ruleHash}'=:rule
        order by (p.bundle->>'configRevision')::bigint desc,p.bundle_ref limit 1
        """).param("t",row.get("tenant_id")).param("s",row.get("source_id")).param("field",row.get("field"))
        .param("iri",row.get("iri")).param("rule",row.get("checked_hash")).query().listOfRows().stream().findFirst()
        .orElseThrow(()->problem(HttpStatus.SERVICE_UNAVAILABLE,"UDP_DOUBT_RULE_UNAVAILABLE"));
  }

  private record Offer(CodelistValueVerifier reader,Set<String> compared,boolean current){}
  private Offer offer(Map<String,Object> target){
    var bundle=LotContract.read((String)target.get("bundle"));
    var leaf=LotContract.read((String)target.get("leaf"));
    var compared=new HashSet<String>();
    for(var route:leaf.at("/codelist/rule/routes"))compared.add(str(route,"field"));
    return new Offer(contract.codes.load(bundle,leaf,
        index(bundle.get("valueMaps"),"valueMapRef").get(str(leaf,"valueMapRef"))),compared,CodelistV3.current(leaf.at("/codelist/rule")));
  }

  static ArrayNode options(CodelistV2Index index,JsonNode offered,java.time.LocalDate today){
    var out=JSON.createArrayNode();
    var seen=new HashMap<List<String>,Map.Entry<ObjectNode,String>>();
    for(var entry:offered){
      String iri=entry.textValue(),label=label(index,iri),detail=null,ended="";
      var concept=index.concept(iri);
      if(concept!=null){
        var parts=new ArrayList<String>();
        for(var code:concept.data().path("notations"))parts.add(code.isTextual()?code.textValue():code.path("value").asText());
        for(var parent:concept.data().path("parents"))parts.add(label(index,parent.textValue()));
        var period=concept.item().period();
        if(period!=null && period.until()!=null && !period.until().isAfter(today)){
          ended="non più in vigore dal "+period.until().format(DAY);
          parts.addFirst(ended);
        }
        if(!parts.isEmpty())detail=text(String.join(" · ",parts));
      }
      var option=out.addObject().put("iri",iri).put("label",text(label)).put("detail",detail);
      String own=text(ended.isEmpty()?iri:ended+" · "+iri);
      var twin=seen.putIfAbsent(Arrays.asList(text(label),detail),Map.entry(option,own));
      // Entries that read the same are told apart by their identifier.
      if(twin!=null){
        twin.getKey().put("detail",twin.getValue());
        option.put("detail",own);
      }
    }
    return out;
  }
  private static String label(CodelistV2Index index,String iri){
    var preferred=index.preferred(iri);
    if(preferred!=null && !preferred.get("text").isBlank())return preferred.get("text");
    var concept=index.concept(iri);
    if(concept!=null)for(var label:concept.data().path("labels"))
      if(!label.path("value").asText().isBlank())return label.get("value").textValue();
    return iri;
  }

  record Choice(UUID doubt,String iri){}

  ObjectNode approve(ServingAuthorizationContext auth,UUID listId,long page,UUID command,List<Choice> choices,String body){
    return tx.execute(status->{
      var access=new Access(auth,DECIDE);
      // A lot being promoted holds the source lock. Waiting is up to the page, never to this connection.
      db.sql("set local lock_timeout='5s'").update();
      lockPerson(auth);
      var replay=db.sql("""
          select body_hash,response::text from ouf_udp.codelist_doubt_command
          where tenant_id=:t and subject=:u and command_key=:k
          """).param("t",auth.tenantId()).param("u",auth.subject()).param("k",command)
          .query((r,i)->new String[]{r.getString(1),r.getString(2)}).optional();
      if(replay.isPresent()){
        if(!replay.get()[0].equals(body))throw problem(HttpStatus.CONFLICT,"UDP_DOUBT_COMMAND_REUSED");
        return (ObjectNode)LotContract.read(replay.get()[1]);
      }
      var list=owned(auth,listId);
      if(page<1 || page>list.pages())throw problem(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_DOUBT_PAGE_INVALID");
      var chosen=new LinkedHashMap<UUID,Choice>();
      for(var choice:choices)if(chosen.put(choice.doubt(),choice)!=null)
        throw problem(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_DOUBT_CHOICE_INVALID");
      if(!new HashSet<>(items(list,page)).containsAll(chosen.keySet()))
        throw problem(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_DOUBT_CHOICE_INVALID");
      if(!chosen.isEmpty())for(var source:db.sql("""
          select distinct s.source_id from ouf_udp.codelist_pending_occurrence o
          join ouf_udp.codelist_property_state s on s.id=o.property_id where o.pending_id in (:ids) order by 1
          """).param("ids",chosen.keySet()).query(String.class).list())
        ApiQuarantineService.lockSource(db,auth.tenantId(),source);
      // Read after the locks: from here no load, recheck or other person can change these doubts.
      var cards=cards(access,chosen.keySet());
      int saved=0;
      for(var choice:chosen.values()){
        var card=cards.get(choice.doubt());
        if(card.state()!=State.OPEN)continue;
        if(choice.iri()!=null && card.proof().get("alternatives").valueStream().noneMatch(e->choice.iri().equals(e.textValue())))
          throw problem(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_DOUBT_CHOICE_INVALID");
        var decision=UUID.randomUUID();
        db.sql("""
            insert into ouf_udp.codelist_decision(id,doubt_id,iri,row_count,tenant_id,source_id,actor_subject,
              authorization_decision_ref,correlation_id,list_id,page)
            values(:id,:doubt,:iri,:n,:t,:s,:u,:auth,:c,:list,:page)
            """).param("id",decision).param("doubt",choice.doubt()).param("iri",choice.iri(),java.sql.Types.VARCHAR)
            .param("n",card.rows()).param("t",auth.tenantId()).param("s",card.sample().get("source_id"))
            .param("u",auth.subject()).param("auth",auth.decisionRef(DECIDE)).param("c",auth.correlationId())
            .param("list",listId).param("page",page).update();
        if(choice.iri()!=null)db.sql("insert into ouf_udp.codelist_decision_work(decision_id) values(:id)")
            .param("id",decision).update();
        saved++;
      }
      db.sql("insert into ouf_udp.codelist_doubt_page(list_id,page) values(:l,:p) on conflict do nothing")
          .param("l",listId).param("p",page).update();
      var response=JSON.createObjectNode().put("contract",CONTRACT).put("listId",listId.toString()).put("page",page)
          .put("saved",saved).put("closedBefore",chosen.size()-saved);
      db.sql("""
          insert into ouf_udp.codelist_doubt_command(tenant_id,subject,command_key,body_hash,response)
          values(:t,:u,:k,:h,cast(:r as jsonb))
          """).param("t",auth.tenantId()).param("u",auth.subject()).param("k",command).param("h",body)
          .param("r",response.toString()).update();
      return response;
    });
  }

  ObjectNode count(ServingAuthorizationContext auth,boolean daily){
    return OwnerDeadline.limit(tx).execute(status->auth.release(daily?notice(auth):summary(auth)));
  }

  /** Column titles and numbers only: this is the one answer a chat may read. */
  ObjectNode summary(ServingAuthorizationContext auth){
    var access=new Access(auth,COUNT);
    var out=JSON.createObjectNode().put("contract",CONTRACT).put("notice",false);
    // One question may survive across several bundles. Count it once and only
    // when the reader may see every contributing scope, as in Access.open().
    record Column(String source,String field,String iri){}
    record Counts(long values,long rows){
      Counts plus(Counts other){return new Counts(values+other.values,rows+other.rows);}
    }
    var authorized=new HashMap<Column,Counts>();
    for(var row:db.sql("""
        with g as materialized (
          select doubt_id,source_id,bundle_ref,field,iri,count(*) n from ouf_udp.codelist_question
          where tenant_id=:t and asking %s group by 1,2,3,4,5),
        questions as (
          select source_id,field,iri,doubt_id,jsonb_agg(distinct access order by access) profiles,sum(n) m
          from g join ouf_udp.codelist_question_access using(bundle_ref,field,iri) group by 1,2,3,4)
        select source_id,field,iri,jsonb_path_query_array(profiles,'$[*][*]')::text access,count(*) n,sum(m) m
        from questions group by source_id,field,iri,profiles
        """.formatted(IN_FORCE)).param("t",access.auth.tenantId()).query().listOfRows()){
      String source=(String)row.get("source_id");
      if(!access.permits(new Scope(source,(String)row.get("access"))))continue;
      var column=new Column(source,(String)row.get("field"),(String)row.get("iri"));
      var counts=new Counts(((Number)row.get("n")).longValue(),((Number)row.get("m")).longValue());
      authorized.merge(column,counts,Counts::plus);
    }
    var total=authorized.values().stream().reduce(new Counts(0,0),Counts::plus);
    out.put("values",total.values()).put("rows",total.rows());
    out.put("columnsTruncated",authorized.size()>200);
    var columns=out.putArray("columns");
    authorized.keySet().stream().sorted(Comparator.<Column>comparingLong(c->authorized.get(c).rows()).reversed()
        .thenComparing(Column::source).thenComparing(Column::field).thenComparing(Column::iri))
        .limit(200).forEach(c->columns.addObject().put("source",text(c.source())).put("column",title(c.field()))
            .put("values",authorized.get(c).values()).put("rows",authorized.get(c).rows()));
    return out;
  }

  ObjectNode notice(ServingAuthorizationContext auth){return notice(auth,java.time.LocalDate.now(zone));}
  /** At most one a day for each person, and only while something waits for them. The first reader of the day takes it. */
  ObjectNode notice(ServingAuthorizationContext auth,java.time.LocalDate day){
    new Access(auth,COUNT);
    var none=JSON.createObjectNode().put("contract",CONTRACT).put("notice",false);
    if(db.sql("select exists(select from ouf_udp.codelist_doubt_notice where tenant_id=:t and subject=:u and day>=cast(:day as date))")
        .param("t",auth.tenantId()).param("u",auth.subject()).param("day",day.toString()).query(Boolean.class).single())return none;
    var out=summary(auth);
    if(out.get("values").longValue()==0 || db.sql("""
        insert into ouf_udp.codelist_doubt_notice as n(tenant_id,subject,day) values(:t,:u,cast(:day as date))
        on conflict(tenant_id,subject) do update set day=excluded.day where n.day<excluded.day
        """).param("t",auth.tenantId()).param("u",auth.subject()).param("day",day.toString()).update()==0)return none;
    return out.put("notice",true);
  }
}
