package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotCompatibility.uuid;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.*;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class OpenDataState {
  static final String CONTRACT="ouf.open-data.v1";
  final JdbcClient db;
  final LotServing lots;
  final OpenDataConfig config;

  OpenDataState(LotServing lots,OpenDataConfig config){
    this.db=lots.db;
    this.lots=lots;
    this.config=config;
    if(config.enabled() && !enabled())
      org.slf4j.LoggerFactory.getLogger(OpenDataState.class).warn("UDP_OPEN_DATA_DISABLED field=runtime");
  }

  boolean enabled(){
    return config.enabled() && OpenDataConfig.plain(config.tenant()) && config.draftHours()>0
        && config.minInterval()!=null && !config.minInterval().isNegative()
        && config.maxWorkers()>0 && config.maxDownloads()>0;
  }
  OpenDataRule rule(JsonNode rule){
    return OpenDataRule.read(rule.toString().getBytes(StandardCharsets.UTF_8),config);
  }

  static final class Problem extends RuntimeException {
    final int status;
    Problem(int status,String code){super(code);this.status=status;}
  }

  String origin(){return config.objectUrlEnabled()?config.publicBaseUrl():null;}

  boolean publishable(String partition,UUID edition){
    try{
      var source=OpenDataSource.current(lots,partition,config.tenant());
      if(source.generation().comparison()==null)return false;
      for(var e:editions(db,partition))if(edition.equals(e.id()) && e.published()!=null && matches(e,source)){
        OpenDataTable.layout(source.data().mapping(),source.visibility().open(),rule(e.rule()));
        return true;
      }
      return false;
    }catch(org.springframework.web.server.ResponseStatusException denied){
      if(denied.getStatusCode().value()==404)return false;
      throw denied;
    }catch(IllegalArgumentException closed){return false;}
  }

  boolean targetsCurrent(UUID edition){
    record Target(UUID edition,String partition){}
    var targets=db.sql("""
        select distinct (t.value->>'edition')::uuid,v.partition_id from ouf_udp.open_data_object o
        cross join lateral jsonb_each(o.targets) t
        left join ouf_udp.open_data_current_object v on v.edition_id=(t.value->>'edition')::uuid
          and v.object_id=(t.value->>'id')::uuid and v.tenant_id=:tenant and v.object_origin=:origin
        where o.edition_id=:edition
        """).param("tenant",config.tenant()).param("origin",origin()).param("edition",edition)
        .query((r,i)->new Target(r.getObject(1,UUID.class),r.getString(2))).list();
    return targets.stream().allMatch(t->t.partition()!=null && publishable(t.partition(),t.edition()));
  }

  String slug(Edition e){
    if(!config.objectUrlEnabled())return str(e.rule(),"name");
    return db.sql("select coalesce(stable_slug,:name) from ouf_udp.open_data where partition_id=:p")
        .param("p",e.partition()).param("name",str(e.rule(),"name")).query(String.class).single();
  }

  boolean matches(Edition e,OpenDataSource source){
    if(!e.matches(source))return false;
    return db.sql("""
        select exists(select from ouf_udp.open_data_edition e join ouf_udp.open_data d using(partition_id)
          where e.id=:id and e.object_origin is not distinct from cast(:origin as text)
            and (e.object_origin is null or (e.object_slug=coalesce(d.stable_slug,e.name)
              and e.object_generation=:generation and e.read_number=:n and e.projection_hash is not null
              and (e.draft or d.object_origin=e.object_origin))))
        """).param("id",e.id()).param("origin",origin(),Types.VARCHAR)
        .param("generation",source.generation().visibleHash()).param("n",source.readNumber()).query(Boolean.class).single();
  }

  record Head(long number,String status,JsonNode rule,JsonNode effective,String meaning,JsonNode waiting){
    ObjectNode json(boolean withdrawn){
      var node=JSON.createObjectNode().put("contract",CONTRACT).put("number",number)
          .put("status",withdrawn?"STOPPED":status).put("withdrawn",withdrawn);
      node.set("rule",rule);
      node.put("stateHash",hash(node));
      node.remove("contract");
      return node;
    }
  }
  static Head head(JdbcClient db,String partition){
    return db.sql("""
        select d.number,d.status,r.rule::text,d.effective_rule::text,d.meaning,d.waiting::text
        from ouf_udp.open_data d left join ouf_udp.open_data_revision r using(partition_id,number)
        where partition_id=:p
        """).param("p",partition).query((r,i)->new Head(r.getLong(1),r.getString(2),json(r.getString(3)),
            json(r.getString(4)),r.getString(5),json(r.getString(6)))).optional()
        .orElse(new Head(0,"OFF",JSON.nullNode(),JSON.nullNode(),null,JSON.nullNode()));
  }
  private static JsonNode json(String text){return text==null?JSON.nullNode():read(text);}

  static record Edition(UUID id,String partition,long number,JsonNode rule,boolean draft,String state,String code,
                        String base,String digest,long read,long visibility,String permit,String meaning,
                        JsonNode report,Instant published){
    boolean ready(){return "READY".equals(state);}
    boolean matches(OpenDataSource source){
      return source.visibility().number()==visibility && source.permit().equals(permit)
          && (!draft || source.readNumber()==read)
          && (!OpenDataSource.hasTerms(rule) || OpenDataSource.meaning(source.data().mapping(),rule).equals(meaning));
    }
    ObjectNode summary(){
      var out=JSON.createObjectNode().put("number",number).put("status",code==null?state:"REFUSED")
          .put("draftHash",digest).put("code",code);
      // Onboarding shows this only to the owner of the practice, who cannot approve without knowing how many rows
      // go out, stay out or wait. Rows and values stay in the preview, under the grants of the viewer.
      for(String key:List.of("rows","notIncluded","toDecide"))
        if(report.path(key).isIntegralNumber())out.set(key,report.get(key));else out.putNull(key);
      out.putArray("files");
      var signals=out.putArray("signals");
      // Only the authorized preview may disclose signals on reserved columns.
      for(var signal:report.path("signals"))if(signal.path("open").asBoolean())signals.add(signal);
      for(String key:List.of("unique","unread"))
        if(report.path(key).isArray())out.set(key,report.get(key));else out.putArray(key);
      return out;
    }
  }
  static List<Edition> editions(JdbcClient db,String partition){
    return db.sql("""
        select * from ouf_udp.open_data_edition where partition_id=:p
          and (state in ('PUBLISHED','COMPUTING') or state='READY' and (not draft or expires_at>clock_timestamp()))
        """).param("p",partition).query((r,i)->new Edition(r.getObject("id",UUID.class),partition,r.getLong("number"),
            LotContract.read(r.getString("rule")),r.getBoolean("draft"),r.getString("state"),r.getString("code"),
            r.getString("base_hash"),r.getString("draft_hash"),r.getLong("read_number"),r.getLong("visibility_number"),
            r.getString("permit"),r.getString("meaning"),json(r.getString("report")),
            r.getTimestamp("published_at")==null?null:r.getTimestamp("published_at").toInstant())).list();
  }

  ObjectNode state(Visibility.DataSet data,boolean withdrawn){
    var now=head(db,data.partition());
    var out=now.json(withdrawn).put("bundleRef",data.ref()).putNull("draft").putNull("published");
    out.set("waiting",now.waiting());
    if(now.waiting().path("rows").asLong()>0)
      out.putObject("waiting").put("code",str(now.waiting(),"code")).putNull("rows");
    for(var e:editions(db,data.partition())){
      if(e.published()!=null){
        var report=e.report();
        out.putObject("published").put("edition",e.published().atOffset(ZoneOffset.UTC).toLocalDate()+"-"+e.id())
            .put("contentHash",str(report,"contentHash")).put("rows",report.path("rows").asLong())
            .put("notIncluded",report.path("notIncluded").asLong()).put("publishedAt",e.published().toString())
            .put("url",config.publicBaseUrl()+"/"+str(e.rule(),"name"));
      }else if(e.draft()){
        out.set("draft",e.summary());
        // The person must know before approving, also when no automatic edition has had the time or the state to say it.
        long unknown=e.ready() && e.code()==null?OpenDataParts.unknown(db,data.partition(),e.id()):0;
        if(unknown>0)out.putObject("waiting").put("code","EXCLUDED_ROWS_UNKNOWN").putNull("rows");
      }
    }
    return out;
  }

  private static long number(JsonNode node,String key,long min){
    var n=node.path(key);
    check(n.isIntegralNumber() && n.canConvertToLong() && n.longValue()>=min);
    return n.longValue();
  }
  private static boolean digest(String s){return s.matches("sha256:[a-f0-9]{64}");}

  JsonNode receive(JsonNode body,String digest,boolean lookup){
    var tenant=str(body,"tenant");
    if(!tenant.equals(config.tenant()))throw new org.springframework.web.server.ResponseStatusException(
        org.springframework.http.HttpStatus.FORBIDDEN);
    var event=UUID.fromString(uuid(body,"eventId"));
    var visibility=new Visibility(db);
    var data=visibility.dataSet(tenant,str(body,"sourceId"),str(body,"bundleRef"));
    var out=JSON.createObjectNode().put("eventId",event.toString()).put("bodyHash",digest);
    var previous=db.sql("select * from ouf_udp.open_data_receipt where event_id=:event")
        .param("event",event).query().listOfRows();
    boolean withdrawn=data!=null && visibility.withdrawn(data.partition());
    if(!previous.isEmpty()){
      var row=previous.getFirst();
      if(data==null || !data.partition().equals(row.get("partition_id")) || !digest.equals(row.get("body_hash")))return null;
      out.put("receiptRef",Objects.toString(row.get("receipt_ref"),null)).put("duplicate",true)
          .put("applied",row.get("receipt_ref")!=null);
    }else if(lookup)out.put("status","ABSENT");
    else {
      if(data==null)return null;
      check(body.size()==12);
      for(String key:List.of("eventId","tenant","sourceId","bundleRef","number","baseNumber","baseHash","action",
          "rule","draftHash","decisionRef","effectiveAt"))check(body.has(key));
      var decision=UUID.fromString(uuid(body,"decisionRef"));
      var at=OffsetDateTime.parse(str(body,"effectiveAt"));
      check(at.getOffset().equals(ZoneOffset.UTC));
      db.sql("insert into ouf_udp.open_data(partition_id,tenant_id) values(:p,:t) on conflict do nothing")
          .param("p",data.partition()).param("t",tenant).update();
      UUID receipt=apply(data.partition(),body,event,withdrawn)?UUID.randomUUID():null;
      db.sql("""
          insert into ouf_udp.open_data_receipt(event_id,partition_id,body_hash,receipt_ref,decision_ref,effective_at)
          values(:id,:p,:hash,:receipt,:decision,:at)
          """).param("id",event).param("p",data.partition()).param("hash",digest).param("receipt",receipt,Types.OTHER)
          .param("decision",decision).param("at",at).update();
      out.put("receiptRef",Objects.toString(receipt,null)).put("duplicate",false).put("applied",receipt!=null);
    }
    out.set("state",data==null?JSON.nullNode():state(data,withdrawn));
    check(LotServing.jsonBytes(out)<=Visibility.EVENT_BYTES);
    return out;
  }

  private boolean apply(String partition,JsonNode body,UUID event,boolean withdrawn){
    String action=str(body,"action"),base=str(body,"baseHash");
    long n=number(body,"number",1),from=number(body,"baseNumber",0);
    check(digest(base) && Set.of("PREPARE","APPROVE","STOP").contains(action));
    var requested="PREPARE".equals(action)?rule(body.get("rule")):null;
    check(requested!=null || body.get("rule").isNull());
    check("APPROVE".equals(action)?digest(str(body,"draftHash")):body.get("draftHash").isNull());
    if(withdrawn)return false;
    var now=head(db,partition);
    if("STOP".equals(action)){
      stop(db,partition,now,Math.max(n,now.number()+1),event);
      return true;
    }
    if(n<=now.number() || from!=now.number() || !base.equals(str(now.json(false),"stateHash")))return false;
    if(requested!=null){
      if(config.objectUrlEnabled() && requested.columns().stream().anyMatch(c->"object_url".equals(c.header())))
        throw new Problem(422,"OPEN_DATA_RESERVED_HEADER");
      db.sql("""
          insert into ouf_udp.open_data_name(tenant_id,name,partition_id) values(:t,:name,:p) on conflict do nothing
          """).param("t",config.tenant()).param("name",requested.name()).param("p",partition).update();
      if(!db.sql("""
          select exists(select from ouf_udp.open_data_name where partition_id=:p and name=:name)
          """).param("p",partition).param("name",requested.name()).query(Boolean.class).single())return false;
      cancel(db,partition,true);
      enqueue(partition,n,body.get("rule"),base);
      return true;
    }
    for(var e:editions(db,partition))if(e.draft() && e.ready() && e.code()==null && n==e.number()
        && base.equals(e.base()) && str(body,"draftHash").equals(e.digest())){
      try{
        if(!matches(e,OpenDataSource.current(lots,partition,config.tenant()))
            || config.objectUrlEnabled() && !targetsCurrent(e.id())){
          if(config.objectUrlEnabled())throw new Problem(412,"OPEN_DATA_DRAFT_CHANGED");
          return false;
        }
      }catch(org.springframework.web.server.ResponseStatusException denied){
        if(denied.getStatusCode().value()==404)return false;
        throw denied;
      }
      revision(db,partition,n,"APPROVE",e.rule(),event);
      cancel(db,partition,false);
      publish(e);
      return true;
    }
    if(config.objectUrlEnabled())throw new Problem(412,"OPEN_DATA_DRAFT_CHANGED");
    return false;
  }

  // While computing, expires_at only bounds retention if the command is cancelled.
  // The approval window starts when a result becomes available.
  void enqueue(String partition,long n,JsonNode rule,String base){
    var id=UUID.randomUUID();
    db.sql("""
        insert into ouf_udp.open_data_edition(id,partition_id,number,name,rule,draft,base_hash,expires_at,state)
        values(:id,:p,:n,:name,cast(:rule as jsonb),:draft,:base,
          case when :draft then clock_timestamp()+:hours*interval '1 hour' end,'COMPUTING')
        """).param("id",id).param("p",partition).param("n",n).param("name",str(rule,"name"))
        .param("rule",rule.toString()).param("draft",base!=null).param("base",base,Types.VARCHAR)
        .param("hours",config.draftHours()).update();
    db.sql("insert into ouf_udp.open_data_job(edition_id,partition_id) values(:id,:p)")
        .param("id",id).param("p",partition).update();
  }

  private static void revision(JdbcClient db,String p,long n,String action,JsonNode rule,UUID event){
    db.sql("""
        insert into ouf_udp.open_data_revision(partition_id,number,action,rule,event_id)
        values(:p,:n,:action,cast(:rule as jsonb),:event)
        """).param("p",p).param("n",n).param("action",action).param("rule",rule.toString())
        .param("event",event,Types.OTHER).update();
  }

  static void finish(JdbcClient db,UUID id){
    db.sql("delete from ouf_udp.open_data_job where edition_id=:id").param("id",id).update();
    db.sql("update ouf_udp.open_data_issue set resolved_at=clock_timestamp() where scope=:scope and resolved_at is null")
        .param("scope",id.toString()).update();
  }

  static void discard(JdbcClient db,UUID id){
    db.sql("""
        update ouf_udp.open_data_edition set
          state=case when state='PUBLISHED' then 'REMOVED' else 'CANCELLED' end,
          removed_at=case when state='PUBLISHED' then clock_timestamp() end,
          report=case when state='PUBLISHED' then report end
        where id=:id and state in ('READY','COMPUTING','PUBLISHED')
        """).param("id",id).update();
    db.sql("update ouf_udp.open_data_file set obsolete=true where edition_id=:id and not obsolete")
        .param("id",id).update();
    OpenDataParts.discard(db,id);
    db.sql("""
        delete from ouf_udp.open_data_object o using ouf_udp.open_data_edition e
        where o.edition_id=e.id and e.id=:id and e.state='CANCELLED' and not e.draft
        """).param("id",id).update();
    finish(db,id);
  }
  static void cancel(JdbcClient db,String p,boolean draft){
    db.sql("""
        select id from ouf_udp.open_data_edition where partition_id=:p and draft=:draft and state in ('READY','COMPUTING')
        """).param("p",p).param("draft",draft).query(UUID.class).list().forEach(id->discard(db,id));
  }
  private static void remove(JdbcClient db,String p){
    db.sql("select id from ouf_udp.open_data_edition where partition_id=:p and state='PUBLISHED'")
        .param("p",p).query(UUID.class).list().forEach(id->discard(db,id));
  }
  static void revoke(JdbcClient db,String p){
    cancel(db,p,true);
    cancel(db,p,false);
    remove(db,p);
    // Keep exclusions. Only an actual withdrawal can erase those decisions.
    db.sql("""
        update ouf_udp.open_data set status='STOPPED',urgent=false,
          waiting='{"code":"PERMISSION_REVOKED","rows":0}'::jsonb where partition_id=:p
        """).param("p",p).update();
    org.slf4j.LoggerFactory.getLogger(OpenDataState.class).warn(
        "UDP_OPEN_DATA_PERMISSION_REVOKED Per ripubblicare occorrono una nuova autorizzazione e una nuova bozza");
  }
  private static void stop(JdbcClient db,String p,Head now,long number,UUID event){
    revision(db,p,number,event==null?"WITHDRAW":"STOP",now.rule(),event);
    cancel(db,p,true);
    cancel(db,p,false);
    remove(db,p);
    // After a stop the same rows can be put forward again, and what the person left out must still be known.
    if(event==null)OpenDataParts.withdraw(db,p);
    db.sql("update ouf_udp.open_data set status='STOPPED',number=:n,waiting=null,urgent=false where partition_id=:p")
        .param("p",p).param("n",number).update();
  }

  String hold(Edition e){return hold(config,e.report(),OpenDataParts.unknown(db,e.partition(),e.id()));}
  /** @param unknown the rows that a person left out and that nobody can tell from the others any more */
  static String hold(OpenDataConfig config,JsonNode report,long unknown){
    long total=report.path("rows").asLong()+report.path("notIncluded").asLong();
    if(total==0)return "EMPTY";
    if(unknown>0)return "EXCLUDED_ROWS_UNKNOWN";
    var decided=java.math.BigDecimal.valueOf(report.path("toDecide").asLong());
    return decided.compareTo(config.holdShare().multiply(java.math.BigDecimal.valueOf(total)))>0?"TOO_MANY_HELD":null;
  }
  static ObjectNode waiting(String code,long rows){
    return JSON.createObjectNode().put("code",code).put("rows",rows);
  }

  boolean unchanged(Edition e){
    if(config.objectUrlEnabled())return false;
    return editions(db,e.partition()).stream().anyMatch(old->old.published()!=null
        && old.report().get("contentHash").equals(e.report().get("contentHash")) && old.rule().equals(e.rule()));
  }

  void publish(Edition e){
    String p=e.partition();
    long count=e.report().path("toDecide").asLong();
    // The automatic threshold protects an existing edition. APPROVE releases the exact reviewed selection.
    long unknown=e.draft()?0:OpenDataParts.unknown(db,p,e.id());
    var hold=e.draft()?null:hold(config,e.report(),unknown);
    boolean replace=hold==null && !unchanged(e);
    if(hold==null)OpenDataParts.adopt(db,p,e.id());
    else OpenDataParts.returned(db,p,e.id());
    if(replace){
      check(db.sql("""
          update ouf_udp.open_data d set stable_slug=coalesce(d.stable_slug,e.name),object_origin=e.object_origin
          from ouf_udp.open_data_edition e where e.id=:id and e.partition_id=d.partition_id
            and (e.object_slug is null or e.object_slug=coalesce(d.stable_slug,e.name))
          """).param("id",e.id()).update()==1);
      remove(db,p);
      check(db.sql("""
          update ouf_udp.open_data_edition set state='PUBLISHED',published_at=clock_timestamp()
          where id=:id and state='READY' and (not draft or expires_at>clock_timestamp())
          """).param("id",e.id()).update()==1);
      db.sql("delete from ouf_udp.open_data_part where edition_id=:id").param("id",e.id()).update();
      finish(db,e.id());
    }else discard(db,e.id());
    String code=hold!=null?hold:count>0?"ROWS_TO_DECIDE":null;
    db.sql("""
        update ouf_udp.open_data set status=:status,observed=:read,number=:n,meaning=:meaning,
          effective_rule=cast(:rule as jsonb),waiting=cast(:waiting as jsonb),urgent=false,
          last_publication=case when :replace then clock_timestamp() else last_publication end where partition_id=:p
        """).param("p",p).param("n",e.number()).param("read",e.read()).param("meaning",e.meaning())
        .param("rule",e.rule().toString()).param("status",hold==null?"ACTIVE":"HELD")
        .param("waiting",code==null?null:waiting(code,"EXCLUDED_ROWS_UNKNOWN".equals(code)?unknown:count).toString(),Types.VARCHAR).param("replace",replace).update();
  }

  private static boolean visible(JsonNode column,Map<String,JsonNode> nodes,Visibility.Open open){
    boolean visible=open.columns().contains(str(column,"iri"));
    var visited=new HashSet<String>();
    for(String id=str(column,"node");visible && !"record".equals(id);){
      var node=nodes.get(id);
      if(node==null || !visited.add(id))return false;
      for(var hop:node.path("path"))visible&=open.links().contains(str(hop,"propertyIri"));
      id=str(node,"parent");
    }
    return visible;
  }

  /** Called by 512 even on a replica with HTTP switched off. Reopening does not expand the effective selection. */
  static void visibility(JdbcClient db,String p,Visibility.Open open,boolean withdrawn,String origin){
    var now=head(db,p);
    if(now.status().equals("OFF") && !db.sql("select exists(select from ouf_udp.open_data where partition_id=:p)")
        .param("p",p).query(Boolean.class).single())return;
    if(withdrawn){stop(db,p,now,now.number()+1,null);return;}
    cancel(db,p,true);
    cancel(db,p,false);
    var mapping=read(db.sql("""
        select b.bundle::text from ouf_udp.lot_partition s join ouf_udp.lot_generation g on s.visible_hash=g.visible_hash
        join ouf_udp.lot_candidate c on c.id=g.candidate_id join ouf_udp.lot_profile b using(bundle_ref) where s.id=:p
        """).param("p",p).query(String.class).single());
    var nodes=index(mapping.get("nodes"),"id");
    OpenDataParts.close(db,p,column->visible(column,nodes,open));
    if(!Set.of("ACTIVE","HELD").contains(now.status()))return;
    ObjectNode effective=now.effective().deepCopy();
    var kept=effective.putArray("columns");
    for(var column:now.effective().get("columns"))if(visible(column,nodes,open))kept.add(column);
    boolean pinned=OpenDataSource.hasTerms(now.effective());
    boolean drift=(pinned || "VERSION".equals(origin))
        && !OpenDataSource.meaning(mapping,now.effective()).equals(now.meaning());
    // Keep the approved revision for review. A later delivery cannot restore an obsolete attestation.
    if(pinned && drift)kept.removeAll();
    boolean reduced=!effective.equals(now.effective());
    if(reduced)remove(db,p);
    boolean changed=kept.isEmpty() || drift;
    String meaning=pinned && reduced && !changed?OpenDataSource.meaning(mapping,effective):now.meaning();
    if(reduced || changed)db.sql("""
        update ouf_udp.open_data set effective_rule=cast(:rule as jsonb),meaning=:meaning,urgent=(:reduced or urgent) and not :changed,
          status=case when :changed then 'HELD' else status end,
          waiting=case when :changed then '{"code":"COLUMNS_CHANGED","rows":0}'::jsonb else waiting end,
          observed=case when :changed then (select read_number from ouf_udp.lot_partition where id=:p) else observed end
        where partition_id=:p
        """).param("p",p).param("rule",effective.toString()).param("meaning",meaning,Types.VARCHAR)
        .param("reduced",reduced).param("changed",changed).update();
  }
}
