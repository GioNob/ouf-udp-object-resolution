package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotCompatibility.*;
import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Who may see the columns and the links of a published data set, after its publication. The state belongs to the data set
 * (lot_partition), not to one version of it, and only this class writes it. The views of V77 apply it to every reading.
 *
 * <pre>
 * OPENED BY THE VERSION (number 0) -- CLOSE, OPEN, another version --> number n, then n+1 ...
 * any of them                      -- withdrawal of the visible version --> WITHDRAWN, for ever
 * </pre>
 *
 * Closing never opens anything, and nothing opens unless a person named it. Every method runs in the transaction of its
 * caller, which holds the lock of the source; here the row of the data set is locked too.
 */
final class Visibility {
  static final int EVENT_BYTES=262_144,LOOKUP_BYTES=4096;
  private static final String CONTRACT="ouf.visibility.v1",OPEN="OPEN";

  /** What is open, by IRI. Everything else is reserved. */
  record Open(SortedSet<String> columns,SortedSet<String> links){
    static final Open NOTHING=new Open(new TreeSet<>(),new TreeSet<>());

    ObjectNode json(){
      var out=JSON.createObjectNode();
      columns.forEach(out.putArray("columns")::add);
      links.forEach(out.putArray("links")::add);
      return out;
    }
    String hash(boolean withdrawn){return LotContract.hash(json().put("contract",CONTRACT).put("withdrawn",withdrawn));}
  }
  /** The state from which another version was approved. */
  record Base(long number,String stateHash){}
  record DataSet(String partition,String ref,JsonNode mapping){}
  record State(long number,Open open,String hash,boolean withdrawn){
    boolean is(long number,String hash){return this.number==number && this.hash.equals(hash);}
  }

  private final JdbcClient db;
  Visibility(JdbcClient db){this.db=db;}

  // The rule

  static Open approved(JsonNode mapping){
    return open(CsvColumnAccess.classification(mapping));
  }
  private static Open open(JsonNode access){
    var open=new Open(new TreeSet<>(),new TreeSet<>());
    for(var column:access.get("labels").properties())if(OPEN.equals(column.getValue().textValue()))open.columns().add(column.getKey());
    for(var link:access.get("relations").properties())if(OPEN.equals(str(link.getValue(),"label")))open.links().add(link.getKey());
    return open;
  }

  /**
   * The state that follows. The order matters: a link is judged on the columns that remain open at the end, never on
   * those asked for.
   */
  static Open next(JsonNode mapping,Open current,Open asked,Open named){
    var columns=allowed(asked.columns(),current.columns(),named.columns());
    ObjectNode wanted=mapping.deepCopy();
    var fields=new HashMap<String,ObjectNode>();
    for(var leaf:wanted.get("include"))fields.put(str(leaf,"field"),(ObjectNode)leaf);
    close(fields.values(),columns);
    for(var leaf:fields.values())if(!CsvLocalKey.technical(leaf))CsvColumnAccess.label(leaf,columns.contains(property(leaf)));
    var result=open(CsvColumnAccess.classification(wanted));
    result.links().retainAll(allowed(asked.links(),current.links(),named.links()));
    return result;
  }
  private static SortedSet<String> allowed(Set<String> asked,Set<String> current,Set<String> named){
    var out=new TreeSet<>(asked);
    out.removeIf(iri->!current.contains(iri) && !named.contains(iri));
    return out;
  }
  // A column made from a reserved one is reserved, and with it the other columns of the same property.
  private static void close(Collection<ObjectNode> leaves,Set<String> open){
    var fields=new HashMap<String,ObjectNode>();
    leaves.forEach(leaf->fields.put(str(leaf,"field"),leaf));
    for(boolean again=true;again;){
      again=false;
      for(var leaf:leaves)if(!CsvLocalKey.technical(leaf))for(var name:leaf.path("dependsOn")){
        var input=fields.get(name.textValue());
        if(CsvLocalKey.technical(input) || !open.contains(property(input)))again|=open.remove(property(leaf));
      }
    }
  }
  private static String property(JsonNode leaf){return str(leaf.get("target"),"propertyIri");}

  // The state in force

  /** The visible version of the data set to which a publication belongs, old or new. Null if UDP does not show one. */
  DataSet dataSet(String tenant,String source,String ref){
    var partitions=db.sql("""
        select id from ouf_udp.lot_partition where id in (select partition_id from ouf_udp.lot_candidate where bundle_ref=:r)
        order by id for update
        """).param("r",ref).query(String.class).list();
    // The publication of a file has one data set. Its state would have no meaning for the others.
    if(partitions.size()!=1)return null;
    return db.sql("""
        select c.bundle_ref,p.bundle::text from ouf_udp.lot_partition s join ouf_udp.lot_generation g on g.visible_hash=s.visible_hash
        join ouf_udp.lot_candidate c on c.id=g.candidate_id join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref
        where s.id=:p and p.tenant_id=:t and p.source_id=:s
        """).param("p",partitions.getFirst()).param("t",tenant).param("s",source)
        .query((rs,n)->new DataSet(partitions.getFirst(),rs.getString(1),read(rs.getString(2)))).optional()
        .filter(found->classified(found.mapping())).orElse(null);
  }
  private static boolean classified(JsonNode mapping){
    return "CSV".equals(mapping.at("/source/mode").textValue()) && CsvColumnAccess.enabled(mapping);
  }

  private Optional<State> saved(String partition){
    return db.sql("""
        select number,columns::text,links::text,state_hash,withdrawn from ouf_udp.publication_visibility_current where partition_id=:p
        """).param("p",partition).query((rs,n)->new State(rs.getLong(1),new Open(texts(read(rs.getString(2))),texts(read(rs.getString(3)))),
            rs.getString(4),rs.getBoolean(5))).optional();
  }
  State state(DataSet data){
    return saved(data.partition()).orElseGet(()->{
      var open=approved(data.mapping());
      return new State(0,open,open.hash(false),false);
    });
  }

  boolean withdrawn(String partition){return saved(partition).map(State::withdrawn).orElse(false);}

  /** One revision more, and with it a new fingerprint for the readers. */
  private void save(String partition,long number,String origin,String ref,Open open,Event event,UUID receipt){
    boolean withdrawn="WITHDRAWAL".equals(origin);
    db.sql("""
        insert into ouf_udp.publication_visibility(partition_id,number,origin,bundle_ref,columns,links,withdrawn,state_hash,
          event_id,body_hash,receipt_ref,decision_ref,effective_at)
        values(:p,:n,:origin,:r,cast(:columns as jsonb),cast(:links as jsonb),:withdrawn,:h,:e,:body,:receipt,:decision,:at)
        """).param("p",partition).param("n",number).param("origin",origin).param("r",ref)
        .param("columns",open.json().get("columns").toString()).param("links",open.json().get("links").toString())
        .param("withdrawn",withdrawn).param("h",open.hash(withdrawn))
        .param("e",event==null?null:event.id(),java.sql.Types.OTHER).param("body",event==null?null:event.digest(),java.sql.Types.VARCHAR)
        .param("receipt",receipt,java.sql.Types.OTHER).param("decision",event==null?null:event.decision(),java.sql.Types.OTHER)
        .param("at",event==null?null:event.effective(),java.sql.Types.TIMESTAMP_WITH_TIMEZONE).update();
    db.sql("update ouf_udp.lot_partition set read_number=read_number+1 where id=:p").param("p",partition).update();
    OpenDataState.visibility(db,partition,open,withdrawn,origin);
  }

  // The messages of the owner

  private record Event(UUID id,String digest,long number,long baseNumber,String baseHash,boolean opening,Open asked,Open named,
                       UUID decision,OffsetDateTime effective){
    static Event of(JsonNode body,String digest){
      exact(body,"eventId","tenant","sourceId","bundleRef","number","baseNumber","baseHash","action","open","opened",
          "decisionRef","effectiveAt");
      String action=str(body,"action"),base=str(body,"baseHash");
      check(Set.of("CLOSE",OPEN).contains(action) && base.matches("sha256:[a-f0-9]{64}"));
      var event=new Event(UUID.fromString(uuid(body,"eventId")),digest,number(body,"number",1),number(body,"baseNumber",0),base,
          OPEN.equals(action),open(body,"open"),open(body,"opened"),UUID.fromString(uuid(body,"decisionRef")),
          OffsetDateTime.parse(str(body,"effectiveAt")));
      check(event.asked().columns().containsAll(event.named().columns()) && event.asked().links().containsAll(event.named().links())
          && (event.opening() || event.named().equals(Open.NOTHING)));
      return event;
    }
    private static long number(JsonNode body,String name,long least){
      check(body.get(name).isIntegralNumber() && body.get(name).canConvertToLong() && body.get(name).longValue()>=least);
      return body.get(name).longValue();
    }
    private static Open open(JsonNode body,String name){
      exact(body.get(name),"columns","links");
      return new Open(texts(body.get(name).get("columns")),texts(body.get(name).get("links")));
    }
  }
  /** Sorted and without duplicates: a list has one way to be written. */
  private static SortedSet<String> texts(JsonNode list){
    check(list.isArray());
    var out=new TreeSet<String>();
    for(var item:list){
      check(item.isTextual() && !item.textValue().isBlank() && (out.isEmpty() || out.last().compareTo(item.textValue())<0));
      out.add(item.textValue());
    }
    return out;
  }

  /** The receipt says what is in force here, applied or not. Null when the event contradicts what is known: 409. */
  JsonNode receive(JsonNode body,String digest){
    var event=Event.of(body,digest);
    var data=dataSet(str(body,"tenant"),str(body,"sourceId"),str(body,"bundleRef"));
    if(data==null)return null;
    var known=known(event.id());
    if(known.isPresent())return replay(known.get(),data,body,digest);
    var now=state(data);
    // A closure approved on a predecessor may arrive after VERSION used its number. Apply only
    // the removals proved by that earlier state. Columns introduced since then were never named.
    String ref=str(body,"bundleRef");
    if(!now.withdrawn() && !event.opening() && !ref.equals(data.ref())){
      var prior=db.sql("""
          select p.bundle::text from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref)
          join ouf_udp.lot_installation i using(bundle_ref) join ouf_udp.lot_attestation a using(attestation_ref)
          where c.partition_id=:p and c.bundle_ref=:r and c.state='PROMOTED'
            and jsonb_exists(a.capabilities,'csvAsset') limit 1
          """).param("p",data.partition()).param("r",ref).query(String.class).optional();
      if(prior.isPresent()){
        var before=at(data.partition(),ref,read(prior.get()),new Base(event.baseNumber(),event.baseHash()));
        var asked=new Open(new TreeSet<>(now.open().columns()),new TreeSet<>(now.open().links()));
        asked.columns().removeIf(x->before.columns().contains(x) && !event.asked().columns().contains(x));
        asked.links().removeIf(x->before.links().contains(x) && !event.asked().links().contains(x));
        var receipt=UUID.randomUUID();
        save(data.partition(),Math.max(now.number()+1,event.number()),"EVENT",data.ref(),
            next(data.mapping(),now.open(),asked,Open.NOTHING),event,receipt);
        return receipt(body,digest,receipt,false,data,state(data));
      }
    }
    if(now.withdrawn() || event.number()<=now.number() || event.opening() && !now.is(event.baseNumber(),event.baseHash()))
      return receipt(body,digest,null,false,data,now);
    var receipt=UUID.randomUUID();
    save(data.partition(),event.number(),"EVENT",data.ref(),next(data.mapping(),now.open(),event.asked(),event.named()),event,receipt);
    return receipt(body,digest,receipt,false,data,state(data));
  }

  JsonNode lookup(JsonNode body,String digest){
    var data=dataSet(str(body,"tenant"),str(body,"sourceId"),str(body,"bundleRef"));
    var known=known(UUID.fromString(uuid(body,"eventId")));
    if(known.isPresent())return replay(known.get(),data,body,digest);
    var out=JSON.createObjectNode().put("status","ABSENT").put("eventId",str(body,"eventId")).put("bodyHash",digest);
    out.set("state",data==null?JSON.nullNode():json(data,state(data)));
    return out;
  }

  private record Known(String partition,String digest,UUID receipt){}
  private Optional<Known> known(UUID event){
    return db.sql("select partition_id,body_hash,receipt_ref from ouf_udp.publication_visibility where event_id=:e").param("e",event)
        .query((rs,n)->new Known(rs.getString(1),rs.getString(2),rs.getObject(3,UUID.class))).optional();
  }
  private JsonNode replay(Known known,DataSet data,JsonNode body,String digest){
    if(data==null || !known.partition().equals(data.partition()) || !known.digest().equals(digest))return null;
    return receipt(body,digest,known.receipt(),true,data,state(data));
  }

  private static JsonNode receipt(JsonNode body,String digest,UUID receipt,boolean duplicate,DataSet data,State now){
    var out=JSON.createObjectNode().put("eventId",str(body,"eventId")).put("bodyHash",digest)
        .put("receiptRef",receipt==null?null:receipt.toString()).put("duplicate",duplicate).put("applied",receipt!=null);
    out.set("state",json(data,now));
    return out;
  }
  private static JsonNode json(DataSet data,State now){
    var out=JSON.createObjectNode().put("number",now.number()).put("stateHash",now.hash()).put("bundleRef",data.ref())
        .put("withdrawn",now.withdrawn());
    out.set("open",now.open().json());
    return out;
  }

  // The life of the versions

  /**
   * Another version takes the place of the visible one. Its labels count as they were approved only if the person saw the
   * state still in force; otherwise what is closed on either side stays closed. Nobody has approved anything when the
   * same version brings its data again: the state does not change.
   * @param base null when the approval does not say what it started from
   * @param enabled false while nobody can change the visibility: then a state exists only if it was changed before
   */
  void follow(String partition,String previous,String ref,JsonNode mapping,Base base,boolean enabled){
    if(previous.equals(ref) || base==null && !classified(mapping))return;
    var saved=saved(partition);
    if(saved.isEmpty() && base==null && !enabled && !db.sql(
        "select exists(select from ouf_udp.open_data where partition_id=:p)").param("p",partition).query(Boolean.class).single())return;
    var before=read(db.sql("select bundle::text from ouf_udp.lot_profile where bundle_ref=:r").param("r",previous).query(String.class).single());
    if(base!=null)CsvComparison.require(classified(before)==classified(mapping),"CSV_VISIBILITY");
    if(saved.isEmpty() && !classified(before))return;
    var now=state(new DataSet(partition,previous,before));
    var own=approved(mapping);
    var named=Open.NOTHING;
    var current=now.open();
    if(base!=null){
      // An ordinary replacement is never a reopening, even when the approved base is still current.
      var approvedBase=now.is(base.number(),base.stateHash())?current:at(partition,previous,before,base);
      current=new Open(new TreeSet<>(current.columns()),new TreeSet<>(current.links()));
      current.columns().retainAll(approvedBase.columns());
      current.links().retainAll(approvedBase.links());
      named=new Open(new TreeSet<>(own.columns()),new TreeSet<>(own.links()));
      for(var prior:db.sql("""
          select distinct p.bundle::text from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
          join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref
          where g.partition_id=:p and c.state='PROMOTED'
          """).param("p",partition).query(String.class).list()){
        var model=read(prior);
        named.columns().removeAll(LotClasses.names(model.get("include")));
        for(var node:model.get("nodes"))for(var hop:node.get("path"))named.links().remove(str(hop,"propertyIri"));
      }
    }
    var open=next(mapping,current,own,named);
    save(partition,now.number()+1,"VERSION",ref,open,null,null);
  }

  private Open at(String partition,String previous,JsonNode before,Base base){
    if(base.number()==0){
      var implicit=approved(before);
      CsvComparison.require(implicit.hash(false).equals(base.stateHash()),"CSV_VISIBILITY");
      return implicit;
    }
    return db.sql("""
        select columns::text,links::text from ouf_udp.publication_visibility
        where partition_id=:p and bundle_ref=:r and number=:n and state_hash=:h and not withdrawn
        """).param("p",partition).param("r",previous).param("n",base.number()).param("h",base.stateHash())
        .query((rs,i)->new Open(texts(read(rs.getString(1))),texts(read(rs.getString(2))))).optional()
        .orElseThrow(()->new CsvComparison.Refusal("CSV_VISIBILITY"));
  }

  /** Only the version that is visible takes the data set with it. Another one is stopped by its own revocation. */
  void withdraw(String tenant,String source,String ref){
    var data=dataSet(tenant,source,ref);
    if(data==null || !data.ref().equals(ref))return;
    var now=state(data);
    if(!now.withdrawn())save(data.partition(),now.number()+1,"WITHDRAWAL",ref,Open.NOTHING,null,null);
  }
}
