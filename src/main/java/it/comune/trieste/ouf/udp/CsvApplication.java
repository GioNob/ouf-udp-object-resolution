package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CsvComparison.require;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/** One immutable preparation shared by both passes and all parts of a lot. */
final class CsvApplication {
  final JsonNode asset,version;
  final UUID ref;
  final String candidate;
  private final Map<String,JsonNode> groups,fields;
  private final Map<String,JsonNode> steps=new HashMap<>();
  private final Map<UUID,Map<Integer,CsvComparison.Resolved>> slots=new HashMap<>();
  private final String root;
  private final JsonNode scope;

  CsvApplication(CsvComparison service,JdbcClient db,JsonNode asset,String candidate,JsonNode bundle,JsonNode event){
    if(service==null)throw new CsvComparison.Wait(5);
    this.asset=asset;
    this.candidate=candidate;
    version=asset.get("version");
    ref=UUID.fromString(str(version,"comparisonRef"));
    var plan=version.get("identityPlan");
    root=plan.at("/groups/0/roleRef").asText();
    groups=index(plan.get("groups"),"group");
    fields=index(bundle.get("include"),"field");
    scope=bundle.get("scope");
    for(var step:plan.get("nodes"))steps.put(str(step,"node")+":"+step.get("step"),step);
    var counts=version.get("confirmedCounts");
    require(event.path("represented").asLong()==counts.path("new").asLong()+counts.path("recognized").asLong()
        && LotOccurrence.heldRows(event)==counts.path("heldRows").asInt(),"CSV_COUNTS");
    int rows=asset.get("rows").intValue();
    for(int first=0;first<rows;first+=1000){
      for(var slot:service.resolve(ref,candidate,first,Math.min(1000,rows-first),access(db,bundle,event),true)){
        slots.computeIfAbsent(slot.role(),ignored->new HashMap<>()).put(slot.ordinal(),slot);
      }
    }
  }

  static CsvComparison.Access access(JdbcClient db,JsonNode bundle,JsonNode event){
    var lot=event.get("lot");
    return (op,start,page)->{
      var scope=bundle.get("scope");
      for(String name:List.of("tenant","sourceId","typeCode"))require(scope.path(name).equals(start.get(name)),"CSV_AUTHORITY");
      require(bundle.path("onboardingVersionId").equals(start.get("practiceRef"))
          && lot.path("partitionKey").equals(start.get("partitionKey")),"CSV_DRIFT");
      require(lot.path("sequenceNo").asLong()==1+start.path("baseSequenceNo").asLong()
          && Objects.equals(lot.path("baseVisibleHash").textValue(),start.has("baseOutcomeHash")
              ?hash(List.of("visible",str(start,"baseOutcomeHash"))):null),"CSV_BASE_CHANGED");
      var state=CsvVersionApi.local(db,op,start,page,null);
      if(!db.sql("select exists(select from ouf_udp.lot_authorized where bundle_ref=:r and enabled and not revoked)")
          .param("r",str(scope,"bundleRef")).query(Boolean.class).single())throw new CsvComparison.Wait(5);
      return state;
    };
  }

  Visibility.Base base(){
    var v=version.path("visibilityBase");
    return v.isObject()?new Visibility.Base(v.get("number").longValue(),str(v,"stateHash")):null;
  }

  /** The registry and the delivery must describe exactly the same objects before the pointer moves. */
  void compose(JdbcClient db,String visible,String previous,CsvComparison.Publication pub){
    LotSets.join(db,()->{
      if(version.at("/confirmedCounts/kept").asInt()>0 || db.sql("""
          select exists(select from ouf_udp.csv_quarantine where ref=:ref and kept)
          """).param("ref",ref).query(Boolean.class).single()){
        require(previous!=null,"CSV_BASE_CHANGED");
        carry(db,visible,previous,pub);
      }
      require(db.sql("""
          select not exists(
            select from (select object_id from ouf_udp.csv_member where generation=:g) m
            full join (select urban_object_id from ouf_udp.lot_object where visible_hash=:h) o
              on o.urban_object_id=m.object_id
            where m.object_id is null or o.urban_object_id is null)
          """).param("g",pub.generation()).param("h",visible).query(Boolean.class).single(),"CSV_INCOMPLETE");
      if(steps.values().stream().anyMatch(s->s.has("recordGroup")))references(db,visible,pub);
    });
  }

  private void carry(JdbcClient db,String visible,String previous,CsvComparison.Publication pub){
    // Fresh values win even when the object is shared with one or more kept roots.
    db.sql("""
        with shared as (select b.shared as content,
            g.document->'columnAccess' as access,g.document->'datatypes' as types
          from ouf_udp.lot_generation g left join ouf_udp.lot_build b using(visible_hash) where g.visible_hash=:h)
        insert into ouf_udp.lot_object(visible_hash,urban_object_id,revision_id,canonical_type,body)
        select :h,o.urban_object_id,o.revision_id,o.canonical_type,
          ouf_udp.retained_body(o.body-'columnAccess'-'datatypes',coalesce(s.types,s.content->'datatypes'))
          ||case when s.types is null then '{}'::jsonb else jsonb_strip_nulls(jsonb_build_object(
            'columnAccess',s.access,'datatypes',s.types)) end
        from ouf_udp.csv_member m join ouf_udp.lot_object o on o.visible_hash=:old and o.urban_object_id=m.object_id
        cross join shared s where m.generation=:g and m.origin_lot<>:lot
        """).param("h",visible).param("old",previous).param("g",pub.generation()).param("lot",pub.lot()).update();
    db.sql("""
        insert into ouf_udp.codelist_projection(visible_hash,urban_object_id,effect_key,decision_id,target_ref,iri,concept,published_at)
        select :h,p.urban_object_id,p.effect_key,p.decision_id,p.target_ref,p.iri,p.concept,p.published_at
        from ouf_udp.codelist_projection p join ouf_udp.csv_member m on m.generation=:g and m.object_id=p.urban_object_id
        where p.visible_hash=:old and m.origin_lot<>:lot and p.iri=any(:iris)
        order by p.position on conflict do nothing
        """).param("h",visible).param("old",previous).param("g",pub.generation()).param("lot",pub.lot())
        .param("iris",fields.values().stream().map(l->l.at("/target/propertyIri").textValue())
            .filter(Objects::nonNull).toArray(String[]::new)).update();
    // Only keep an edge actually published by that role. A reference to another root is handled below.
    db.sql("""
        with roles as (select (x->>'roleRef')::uuid role_id,x->>'propertyIri' iri,x->>'direction' dir
          from jsonb_array_elements(cast(:plan as jsonb)) x where not jsonb_exists(x,'recordGroup')),
        wanted as (
          select distinct case when dir='FORWARD' then s.parent_id else s.object_id end a,iri,
            case when dir='FORWARD' then s.object_id else s.parent_id end b
          from ouf_udp.csv_support s join roles using(role_id)
          join ouf_udp.csv_published_effect e on e.ref=:ref and e.action='KEPT' and e.old_id=s.root_id
          where s.generation=:g)
        insert into ouf_udp.lot_edge(visible_hash,source_object_id,relation_iri,target_object_id)
        select :h,a,iri,b from wanted join ouf_udp.lot_edge o
          on o.visible_hash=:old and o.source_object_id=a and o.relation_iri=iri and o.target_object_id=b
        left join ouf_udp.lot_edge n on n.visible_hash=:h and n.source_object_id=a and n.relation_iri=iri and n.target_object_id=b
        where n.visible_hash is null
        """).param("h",visible).param("old",previous).param("ref",ref).param("g",pub.generation())
        .param("plan",version.at("/identityPlan/nodes").toString()).update();
  }

  /** Revisit the original reference even after several kept versions. Both ends must still be members.
   * The original canonical key proves the match. A fingerprint alone never selects a destination. */
  private void references(JdbcClient db,String visible,CsvComparison.Publication pub){
    db.sql("""
        with roles as (
          select (x->>'roleRef')::uuid role_id,x->>'propertyIri' iri,x->>'direction' dir
          from jsonb_array_elements(cast(:plan as jsonb)) x where jsonb_exists(x,'recordGroup')),
        targets as (
          select i.digest,i.canonical,m.object_id,m.origin_lot from ouf_udp.csv_member m join ouf_udp.csv_identity i
          on i.source=m.source and i.object_id=m.object_id where m.generation=:g and m.is_root),
        refs as materialized (
          select r.object_id root,s.parent_id origin,s.role_id,s.digest,iri,dir,t.object_id dest
          from ouf_udp.csv_member r join ouf_udp.csv_comparison j on j.source=r.source and j.lot=r.origin_lot and j.seq=r.origin_seq
          join ouf_udp.csv_slot s on s.ref=j.ref and s.pos=r.origin_pos and s.kind='REFERENCE'
          join roles using(role_id)
          join ouf_udp.csv_member p on p.generation=r.generation and p.object_id=s.parent_id
          left join targets t on t.digest=s.digest and t.canonical=s.canonical
            and not exists(select from ouf_udp.csv_quarantine q where q.ref=:ref and q.target_id=t.object_id)
          where r.generation=:g and r.is_root and (r.origin_lot<>:lot or t.origin_lot is distinct from :lot)),
        opened as (
          insert into ouf_udp.lot_open_link(visible_hash,origin,relation_iri,direction,key_hash,link_hash)
          select :h,origin,iri,dir,digest,sha256(convert_to(jsonb_build_array(origin,iri,dir,digest)::text,'UTF8'))
          from refs where dest is null on conflict do nothing),
        supported as (
          insert into ouf_udp.csv_support select :g,root,dest,origin,role_id from refs where dest is not null
          on conflict do nothing),
        edges as (select distinct case when dir='FORWARD' then origin else dest end a,iri,
          case when dir='FORWARD' then dest else origin end b from refs where dest is not null and dest<>origin)
        insert into ouf_udp.lot_edge(visible_hash,source_object_id,relation_iri,target_object_id)
        select :h,a,iri,b from edges left join ouf_udp.lot_edge n
          on n.visible_hash=:h and n.source_object_id=a and n.relation_iri=iri and n.target_object_id=b
        where n.visible_hash is null
        """).param("plan",version.at("/identityPlan/nodes").toString()).param("g",pub.generation()).param("ref",ref)
        .param("lot",pub.lot()).param("h",visible).update();
  }

  /** Reconstruct the complete typed key from the delivered original, before any presentation transform. */
  LotGraph.Contribution apply(LotGraph.Contribution c){
    var at=c.position();
    var def=at.step()==0?groups.get(at.group()):steps.get(at.node()+":"+at.step());
    require(def!=null && at.indices().isEmpty(),"CSV_ROLE");
    var column=slots.get(UUID.fromString(str(def,"roleRef")));
    require(column!=null,"CSV_INCOMPLETE");
    var slot=column.get(Math.toIntExact(at.ordinal()));
    require(slot!=null,"CSV_INCOMPLETE");
    boolean reference=def.has("recordGroup");
    if(def.has("key"))verifyKey(def,slot,c.record(),reference || at.step()==0);
    // A reference can be stated by the row without a handoff for its destination.
    if(at.step()==0)for(var step:steps.values())if(step.has("recordGroup")){
      var refs=slots.get(UUID.fromString(str(step,"roleRef")));
      var target=refs==null?null:refs.get(slot.ordinal());
      if(target!=null)verifyKey(step,target,c.record(),true);
      else if(root.equals(str(step,"parentRoleRef")))for(var k:step.get("key"))
        require(LotValues.missing(c.record().path(str(k,"field"))),"CSV_INCOMPLETE");
    }
    require(reference || slot.id()!=null,"CSV_COMPARISON");
    return slot.id()==null?c:c.resolved(slot.id());
  }

  private void verifyKey(JsonNode def,CsvComparison.Resolved slot,JsonNode record,boolean recordKey){
    var parts=JSON.createArrayNode();
    for(var k:def.get("key")){
      String field=str(k,"field");
      var value=LotValues.keyPart(str(fields.get(field),"reader"),record.path(field));
      require(value!=null,"CSV_COMPARISON");
      parts.add(value);
    }
    var full=List.of("ouf.csv-version.v1",str(scope,"tenant"),str(scope,"sourceId"),
        recordKey?root:str(def,"roleRef"),recordKey?"LOT":str(def,"identityScope"),parts);
    require(canonicalText(JSON.valueToTree(full)).equals(slot.canonical()),"CSV_COMPARISON");
  }
}
