package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CsvComparison.require;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;

/** All queries run under the comparison lock. Publication also holds the source lock. */
final class CsvVersionSql {
  private final JdbcTemplate db;
  CsvVersionSql(JdbcTemplate db){
    this.db=new JdbcTemplate(Objects.requireNonNull(db.getDataSource()));
    this.db.setFetchSize(512);
  }

  /** These statements read every row of a comparison, written moments ago: the statistics still describe empty tables
   * and make the planner repeat an index scan for each row. A set join costs the same with any statistics.
   * It reads whole tables unless told where to look, so each statement names its source or its generations. */
  private void joinSets(Runnable work){
    planNow(()->{
      String loops=set("enable_nestloop","off"),jit=set("jit","off"); // the price of a forbidden loop alone would start it
      work.run();
      set("enable_nestloop",loops); // after a failure the transaction ends, and the settings with it
      set("jit",jit);
    });
  }
  /** A pooled connection keeps the plan of a repeated statement, even one chosen when the tables were empty:
   * it would then read a whole table for each row or page. Planning again looks at their real size. */
  private void planNow(Runnable work){
    String plans=set("plan_cache_mode","force_custom_plan");
    work.run();
    set("plan_cache_mode",plans);
  }
  private String set(String name,String value){
    String before=db.queryForObject("select current_setting(?)",String.class,name);
    db.queryForObject("select set_config(?,?,true)",String.class,name,value);
    return before;
  }

  void receive(UUID ref,JsonNode group,CsvIdentities.Intake data){
    int batch=group.get("groupNo").asInt(), first=group.get("firstRow").asInt(), last=group.get("lastRow").asInt();
    planNow(()->require(!db.queryForObject("""
        select exists(select from ouf_udp.csv_input where ref=? and pos between ? and ?)
        """,Boolean.class,ref,first,last),"CSV_GROUP_CONFLICT"));
    db.update("insert into ouf_udp.csv_batch values(?,?,?,?,?,?)",
        ref,batch,first,last,str(group,"itemsHash"),canonicalText(group));
    db.update("""
        insert into ouf_udp.csv_input
        select ?,?,* from jsonb_to_recordset(?::jsonb)
          x(pos int,label text,row_hash text,kind text,digest text,canonical text)
        """,ref,batch,data.rows().toString());
    db.update("""
        insert into ouf_udp.csv_slot(ref,pos,role_id,parent_role,depth,kind,digest,canonical,seed)
        select ?,* from jsonb_to_recordset(?::jsonb)
          x(pos int,role_id uuid,parent_role uuid,depth int,kind text,digest text,canonical text,seed uuid)
        """,ref,data.slots().toString());
  }

  /** H of an ordered array without ever retaining the full array. */
  private static final class Digest {
    private final MessageDigest md;
    private int size;
    Digest(){
      try{md=MessageDigest.getInstance("SHA-256");}
      catch(NoSuchAlgorithmException impossible){throw new IllegalStateException(impossible);}
      md.update((byte)'[');
    }
    void add(JsonNode item){
      if(size++>0)md.update((byte)',');
      md.update(canonicalText(item).getBytes(StandardCharsets.UTF_8));
    }
    String finish(){
      md.update((byte)']');
      return "sha256:"+HexFormat.of().formatHex(md.digest());
    }
  }

  void verify(UUID ref,JsonNode start,JsonNode finish){
    var groups=new Digest();
    int[] next={0};
    db.query("select * from ouf_udp.csv_batch where ref=? order by num",(RowCallbackHandler)r->{
      require(r.getInt("num")==groups.size+1 && r.getInt("first_row")==next[0],"CSV_INCOMPLETE");
      next[0]=r.getInt("last_row")+1;
      var body=read(r.getString("body"));
      require(hash(body.get("items")).equals(r.getString("items_hash")),"CSV_DRIFT");
      groups.add(JSON.createObjectNode().put("groupNo",r.getInt("num")).put("itemsHash",r.getString("items_hash")));
    },ref);
    require(groups.size==finish.path("groupCount").asInt() && next[0]==start.get("rows").asInt(),"CSV_INCOMPLETE");
    require(groups.finish().equals(str(finish,"groupsHash")),"CSV_HASH");
    var hashes=new Digest();
    var labels=new Digest();
    db.query("select pos,row_hash,label from ouf_udp.csv_input where ref=? order by pos",(RowCallbackHandler)r->{
      require(r.getInt(1)==hashes.size,"CSV_INCOMPLETE");
      hashes.add(JSON.getNodeFactory().textNode(r.getString(2)));
      labels.add(JSON.getNodeFactory().textNode(r.getString(3)));
    },ref);
    require(hashes.size==next[0],"CSV_INCOMPLETE");
    require(hashes.finish().equals(str(start,"rowHashesHash")) && labels.finish().equals(str(start,"rowGroupsHash")),"CSV_HASH");
  }

  static final String EFFECTS="""
      with input as materialized (select * from ouf_udp.csv_input where ref=?),
      incoming as (select digest,pos from input where kind='VALID'),
      held as (select distinct digest from input where kind='HELD'),
      prior as (
        select i.digest,i.object_id,l.generation,l.origin_seq,l.origin_pos,h.object_id is not null active
        from ouf_udp.csv_last_root l join ouf_udp.csv_identity i on i.source=l.source and i.object_id=l.object_id
        left join ouf_udp.csv_member h on h.generation=? and h.object_id=l.object_id and h.is_root
        where l.source=?
      ), changes as (
        select coalesce(v.digest,p.digest) digest,v.pos,p.object_id,p.generation,p.origin_seq,p.origin_pos,p.active,
          b.digest is not null held,
          v.pos is null and b.digest is null and exists(select from held where digest is null) doubtful
        from incoming v full join prior p on p.digest=v.digest
        left join held b on b.digest=p.digest
        where v.pos is not null or p.active
      )
      insert into ouf_udp.csv_effect(ref,idx,digest,action,pos,uncertain,previous,old_id)
      select ?,row_number() over(order by digest collate "C")-1,digest,
        case when pos is null then case when held or (doubtful and not ?) then 'KEPT' else 'CEASED' end
          when object_id is null then 'NEW' when active then 'RECOGNIZED' else 'RETURNED' end,
        pos,doubtful,
        case when object_id is not null then jsonb_build_object('id',object_id,'ordinal',origin_pos,
          'sequenceNo',origin_seq,'active',active,'linkedIds',coalesce(
            -- Only the links of this root in the version that had it last. This order belongs to the primary key alone:
            -- no other index, which would read the whole version for each root, can look as good.
            (select array_agg(distinct l.object_id order by l.object_id) from (
              select s.object_id from ouf_udp.csv_support s where s.generation=c.generation and s.root_id=c.object_id
              order by s.parent_id,s.role_id,s.object_id offset 0) l),'{}')) end,object_id
      from changes c
      """;

  void effects(UUID ref,long source,UUID head,boolean confirmed){joinSets(()->compare(ref,source,head,confirmed));}
  private void compare(UUID ref,long source,UUID head,boolean confirmed){
    require(!db.queryForObject("""
        with keys as (
          select digest,canonical,kind='VALID' valid from ouf_udp.csv_input where ref=? and digest is not null
          union all select digest,canonical,false from ouf_udp.csv_slot where ref=? and digest is not null
        ), grouped as (
          select digest,min(canonical) lo,max(canonical) hi,count(*) filter(where valid) n from keys group by digest
        )
        select exists(select from grouped g left join ouf_udp.csv_identity i on i.source=? and i.digest=g.digest
          where n>1 or lo<>hi or i.canonical<>lo)
        """,Boolean.class,ref,ref,source),"CSV_COMPARISON");
    db.update(EFFECTS,ref,head,source,ref,confirmed);
  }

  private static final String ITEM="jsonb_build_object('ordinal',pos,'action',action,'previous',previous,'uncertain',uncertain)";

  void differences(UUID ref,long offset,int count,ObjectNode out){planNow(()->page(ref,offset,count,out));}
  private void page(UUID ref,long offset,int count,ObjectNode out){
    var items=out.put("offset",offset).putNull("nextOffset").putArray("items");
    db.query(connection->{
      var ps=connection.prepareStatement("select "+ITEM+" from ouf_udp.csv_effect where ref=? and idx>=? order by idx limit ?");
      ps.setObject(1,ref);
      ps.setLong(2,offset);
      ps.setInt(3,count+1);
      ps.setFetchSize(8);
      return ps;
    },rs->{
      require(rs.next(),"CSV_REF");
      int used=CsvComparison.bytes(out)-4;
      while(items.size()<count){
        var row=read(rs.getString(1));
        int size=CsvComparison.bytes(row)+(items.isEmpty()?0:1);
        boolean more=rs.next();
        int cursor=more?Long.toString(offset+items.size()+1).length():4;
        if(used+size+cursor>CsvComparison.MIB)break;
        items.add(row);
        used+=size;
        if(!more)return out;
      }
      require(!items.isEmpty(),"UDP_LOT_TOO_LARGE");
      return out.put("nextOffset",offset+items.size());
    });
  }
  ObjectNode summary(UUID ref){
    var counts=db.queryForObject("""
        select jsonb_build_object('rows',count(*),'heldRows',count(*) filter(where kind='HELD'),
          'excluded',count(*) filter(where kind='EXCLUDED'),'identicalCopies',count(*) filter(where kind='COPY'),
          'notRecords',count(*) filter(where kind='OTHER'),'represented',count(*) filter(where kind='VALID')) ||
          (select jsonb_build_object('new',count(*) filter(where action='NEW'),
            'recognized',count(*) filter(where action in ('RECOGNIZED','RETURNED')),
            'returned',count(*) filter(where action='RETURNED'),'ceased',count(*) filter(where action='CEASED'),
            'kept',count(*) filter(where action='KEPT'),'uncertain',count(*) filter(where uncertain))
            from ouf_udp.csv_effect where ref=?)
        from ouf_udp.csv_input where ref=?
        """,String.class,ref,ref);
    var digest=new Digest();
    db.query("select digest,"+ITEM+" from ouf_udp.csv_effect where ref=? order by idx",(RowCallbackHandler)r->{
      var effect=(ObjectNode)read(r.getString(2));
      digest.add(effect.put("keyHash",r.getString(1)));
    },ref);
    var totals=(ObjectNode)read(counts);
    var result=JSON.createObjectNode().put("effectsHash",digest.finish());
    result.set("uncertain",totals.remove("uncertain"));
    result.set("counts",totals);
    return result;
  }

  void reserve(UUID ref,long source){joinSets(()->choose(ref,source));}
  private void choose(UUID ref,long source){
    int max=db.queryForObject("select coalesce(max(depth),0) from ouf_udp.csv_slot where ref=?",Integer.class,ref);
    for(int depth=0;depth<=max;depth++){
      // All occurrences of a keyed role have the same depth. Select once even for shared objects.
      db.update("""
          with choices as (
            select a.pos,a.role_id,p.object_id parent,
              case when a.kind='REFERENCE' then coalesce(t.object_id,k.old_id)
                else coalesce(i.object_id,b.object_id,first_value(a.seed) over(
                  partition by a.digest,case when a.kind='CHILD' then p.object_id end,a.role_id order by a.pos)) end chosen
            from ouf_udp.csv_slot a
            left join ouf_udp.csv_slot p on p.ref=a.ref and p.pos=a.pos and p.role_id=a.parent_role
            left join ouf_udp.csv_identity i on i.source=? and i.digest=a.digest and i.canonical=a.canonical
            left join ouf_udp.csv_identity b on b.source=? and b.parent_id=p.object_id and b.role_id=a.role_id and a.kind='CHILD'
            left join ouf_udp.csv_slot t on a.kind='REFERENCE' and t.ref=a.ref and t.depth=0
              and t.digest=a.digest and t.canonical=a.canonical
            left join ouf_udp.csv_effect k on a.kind='REFERENCE' and k.ref=a.ref and k.digest=a.digest and k.action='KEPT'
            where a.ref=? and a.depth=? and (a.depth=0 or p.object_id is not null)
          )
          update ouf_udp.csv_slot s set parent_id=c.parent,object_id=c.chosen
          from choices c where s.ref=? and s.pos=c.pos and s.role_id=c.role_id
          """,source,source,ref,depth,ref);
    }
  }

  void publish(UUID ref,long source,UUID head,CsvComparison.Publication pub,long seq){
    joinSets(()->register(ref,source,head,pub,seq));
  }
  private void register(UUID ref,long source,UUID head,CsvComparison.Publication pub,long seq){
    // Keep approval, differences and effectsHash intact. Only a confirmed active
    // predecessor may survive a rejected replacement, never a RETURNED object.
    db.update("""
        with held as (
          insert into ouf_udp.csv_quarantine(ref,pos,candidate_id,target_id,kept)
          select distinct j.ref,q.ordinal::int,c.id,s.object_id,e.action='RECOGNIZED'
          from ouf_udp.csv_comparison j
          join ouf_udp.lot_candidate c on c.bundle_ref=j.publication and c.lot->>'lotId'=j.lot::text
            and c.outcome->>'outcomeHash'=j.outcome and c.quarantined_rows>0
          join ouf_udp.lot_rejection q on q.candidate_id=c.id
          join ouf_udp.csv_slot s on s.ref=j.ref and s.pos=q.ordinal and s.depth=0
          join ouf_udp.csv_effect e on e.ref=j.ref and e.pos=q.ordinal
          where j.ref=? and j.generation=?
          returning candidate_id,kept)
        update ouf_udp.lot_candidate c set quarantine_kept=totals.kept
        from (select candidate_id,count(*) filter(where kept) as kept from held group by candidate_id) totals
        where c.id=totals.candidate_id
        """,ref,pub.generation());
    db.update("""
        insert into ouf_udp.csv_identity(source,object_id,role_id,parent_id,digest,canonical)
        select distinct on (s.object_id) ?,s.object_id,s.role_id,
          case when s.kind='CHILD' then s.parent_id end,s.digest,s.canonical
        from ouf_udp.csv_published_slot s left join ouf_udp.csv_identity i on i.source=? and i.object_id=s.object_id
        where s.ref=? and s.object_id is not null and s.kind<>'REFERENCE' and i.object_id is null
        order by s.object_id,s.pos
        """,source,source,ref);
    // A UUID collision must never silently turn a new slot into an unrelated object. With another source, the primary key
    // has already stopped it.
    require(!db.queryForObject("""
        select exists(select from ouf_udp.csv_published_slot s left join ouf_udp.csv_identity i on i.source=? and i.object_id=s.object_id
          where s.ref=? and s.object_id is not null and s.kind<>'REFERENCE'
            and (i.object_id is null or i.role_id<>s.role_id or i.canonical is distinct from s.canonical
              or (s.kind='CHILD' and i.parent_id is distinct from s.parent_id)))
        """,Boolean.class,source,ref),"CSV_COMPARISON");
    var generation=pub.generation();
    db.update("""
        with kept as (select old_id from ouf_udp.csv_published_effect where ref=? and action='KEPT'),
        carry as (
          select old_id object_id,true is_root from kept
          union select s.object_id,false from ouf_udp.csv_support s join kept on old_id=s.root_id
            where s.generation=? and not exists(select from ouf_udp.csv_member r
              where r.generation=s.generation and r.object_id=s.object_id and r.is_root)
        ), members as (
          select object_id,depth=0 is_root,?::uuid lot,?::bigint seq,pos,true fresh
          from ouf_udp.csv_published_slot where ref=? and kind<>'REFERENCE' and object_id is not null
          union all
          select m.object_id,c.is_root,m.origin_lot,m.origin_seq,m.origin_pos,false
          from carry c join ouf_udp.csv_member m using(object_id) where m.generation=?
        )
        insert into ouf_udp.csv_member
        select distinct on(object_id) ?,?,object_id,is_root,lot,seq,pos
        from members order by object_id,fresh desc,pos
        """,ref,head,pub.lot(),seq,ref,head,source,generation);
    db.update("""
        insert into ouf_udp.csv_support
        select ?,r.object_id,s.object_id,s.parent_id,s.role_id
        from ouf_udp.csv_published_slot s join ouf_udp.csv_slot r on r.ref=s.ref and r.pos=s.pos and r.depth=0
        where s.ref=? and s.depth>0 and s.object_id is not null
          and not exists(select from ouf_udp.csv_quarantine q where q.ref=s.ref and q.target_id=s.object_id)
        union
        select ?,s.root_id,s.object_id,s.parent_id,s.role_id
        from ouf_udp.csv_support s join ouf_udp.csv_published_effect e on e.old_id=s.root_id and e.ref=? and e.action='KEPT'
        join ouf_udp.csv_member m on m.generation=? and m.object_id=s.object_id
        join ouf_udp.csv_member p on p.generation=m.generation and p.object_id=s.parent_id
        where s.generation=? and not exists(select from ouf_udp.csv_quarantine q where q.ref=e.ref and q.target_id=s.object_id)
        """,generation,ref,generation,ref,generation,head);
    // Two statements under the source lock: "on conflict" would try each line on its own.
    db.update("""
        update ouf_udp.csv_last_root l set generation=m.generation,origin_seq=m.origin_seq,origin_pos=m.origin_pos
        from ouf_udp.csv_member m where m.generation=? and m.is_root and l.source=? and l.object_id=m.object_id
        """,generation,source);
    db.update("""
        insert into ouf_udp.csv_last_root
        select source,object_id,generation,origin_seq,origin_pos from ouf_udp.csv_member m
        where m.generation=? and m.is_root
          and not exists(select from ouf_udp.csv_last_root l where l.source=? and l.object_id=m.object_id)
        """,generation,source);
    require(db.queryForObject("""
        select (select count(*) from ouf_udp.csv_member where generation=? and is_root)
             = (select count(*) from ouf_udp.csv_published_effect where ref=? and action<>'CEASED')
          -- The links of the new generation, all together: none points outside. The identities were checked above.
          and not exists(select from ouf_udp.csv_support s
            left join ouf_udp.csv_member r on r.generation=s.generation and r.object_id=s.root_id and r.is_root
            left join ouf_udp.csv_member o on o.generation=s.generation and o.object_id=s.object_id
            left join ouf_udp.csv_member p on p.generation=s.generation and p.object_id=s.parent_id
            where s.generation=? and (r.object_id is null or o.object_id is null or p.object_id is null))
        """,Boolean.class,generation,ref,generation),"CSV_COMPARISON");
  }
}
