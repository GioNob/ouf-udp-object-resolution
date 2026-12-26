package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * The objects of a generation counted by class: all that an authorization can depend on in them, unless it names a single
 * object. Written with the objects, so that LotOverview learns from a few classes what a reader can see of all of them.
 *
 * The properties that an object has are not part of its class, or a file with many optional columns would have as many
 * classes as rows: they are counted apart, by their places in the order of names().
 */
final class LotClasses {
  /** In the place of an identifier. Never the one of an object. */
  static final UUID ANY=new UUID(0,0);
  static final List<String> TABLES=List.of("lot_class","lot_presence","lot_link_class");
  private record Kind(UUID id,String type,String body){}
  private record Member(Kind kind,List<Integer> present){}
  private record Link(UUID source,String iri,UUID target){}
  private final Map<String,Member> members=new HashMap<>();
  private final Map<Kind,Map<List<Integer>,Long>> written=new LinkedHashMap<>();
  private final Map<Link,Long> links=new HashMap<>();

  /** Every property that the publication can give to an object, always in the same order. */
  static List<String> names(JsonNode include){
    var names=new TreeSet<String>();
    for(var leaf:include){
      String iri=leaf.at("/target/propertyIri").textValue();
      if(iri!=null)names.add(iri);
    }
    return List.copyOf(names);
  }

  /** @param objects by identifier, without the part of a body that is the same for all */
  LotClasses(JsonNode include,Map<String,JsonNode> objects){
    var names=names(include);
    var places=new HashMap<String,Integer>();
    for(String name:names)places.put(name,places.size());
    var kinds=new HashMap<String,Kind>();
    objects.forEach((id,object)->{
      String body=body(object);
      var present=new ArrayList<Integer>();
      object.get("properties").fieldNames().forEachRemaining(iri->present.add(Objects.requireNonNull(places.get(iri),"UDP_LOT_PROPERTY_UNKNOWN")));
      Collections.sort(present);
      members.put(id,new Member(kinds.computeIfAbsent(body,k->new Kind(UUID.nameUUIDFromBytes(k.getBytes(StandardCharsets.UTF_8)),
          str(object,"typeCode"),k)),present));
    });
  }

  /** A body that LotServing judges as it judges the one of the object. */
  private static String body(JsonNode object){
    var body=JSON.createObjectNode().put("typeCode",str(object,"typeCode")).put("classIri",str(object,"classIri"));
    body.set("labels",object.path("labels"));
    // A geometry needs one more permission, also for the properties computed from it.
    var geometries=body.putObject("properties");
    var inputs=body.putObject("inputRefs");
    sorted(object.get("properties")).forEach((iri,value)->{
      if(value.has("geoJson"))geometries.putObject(iri).put("geoJson",true);
    });
    sorted(object.path("inputRefs")).forEach((name,ref)->{
      var input=inputs.putObject(name);
      sorted(ref).forEach((field,value)->input.set(field,
          Set.of("objectId","revisionId").contains(field) && identifier(value)?JSON.valueToTree(ANY):value));
    });
    return body.toString();
  }
  private static SortedMap<String,JsonNode> sorted(JsonNode object){
    var sorted=new TreeMap<String,JsonNode>();
    object.properties().forEach(e->sorted.put(e.getKey(),e.getValue()));
    return sorted;
  }
  private static boolean identifier(JsonNode value){
    try{return value.isTextual() && UUID.fromString(value.textValue()).toString().equals(value.textValue());}
    catch(IllegalArgumentException other){return false;}
  }

  /** The class of an object, to be written with it. */
  String of(String id){return members.get(id).kind().id().toString();}
  /** An object written now, and not by another part that has it too. */
  void add(String id){
    var member=members.get(id);
    written.computeIfAbsent(member.kind(),k->new HashMap<>()).merge(member.present(),1L,Long::sum);
  }
  /** A link written now, between two of these objects. Between two parts it is counted by the statement that writes it. */
  void link(String source,String iri,String target){
    links.merge(new Link(members.get(source).kind().id(),iri,members.get(target).kind().id()),1L,Long::sum);
  }

  void write(JdbcClient db,String visible,UUID part){
    var kinds=List.copyOf(written.entrySet());
    if(!kinds.isEmpty())db.sql("""
        insert into ouf_udp.lot_class(visible_hash,part,class,type_code,body,objects,present,always)
        select :h,:part,cast(x.class as uuid),x.type,cast(x.body as jsonb),x.n,cast(x.present as integer[]),cast(x.always as integer[])
        from unnest(cast(:class as text[]),cast(:type as text[]),cast(:body as text[]),cast(:n as bigint[]),cast(:present as text[]),
          cast(:always as text[])) as x(class,type,body,n,present,always)
        """).param("h",visible).param("part",part).param("class",texts(kinds,k->k.getKey().id().toString()))
        .param("type",texts(kinds,k->k.getKey().type())).param("body",texts(kinds,k->k.getKey().body()))
        .param("n",kinds.stream().map(k->k.getValue().values().stream().mapToLong(Long::longValue).sum()).toArray(Long[]::new))
        .param("present",texts(kinds,k->array(k.getValue().keySet().stream().flatMap(List::stream).distinct().sorted().toList())))
        .param("always",texts(kinds,k->array(always(k.getValue().keySet())))).update();
    record Presence(Kind kind,List<Integer> places,long objects){}
    var presences=kinds.stream().flatMap(k->k.getValue().entrySet().stream().map(p->new Presence(k.getKey(),p.getKey(),p.getValue()))).toList();
    if(!presences.isEmpty())db.sql("""
        insert into ouf_udp.lot_presence(visible_hash,part,class,present,objects)
        select :h,:part,cast(x.class as uuid),cast(x.present as integer[]),x.n
        from unnest(cast(:class as text[]),cast(:present as text[]),cast(:n as bigint[])) as x(class,present,n)
        """).param("h",visible).param("part",part).param("class",texts(presences,p->p.kind().id().toString()))
        .param("present",texts(presences,p->array(p.places())))
        .param("n",presences.stream().map(Presence::objects).toArray(Long[]::new)).update();
    var counted=List.copyOf(links.entrySet());
    if(!counted.isEmpty())db.sql("""
        insert into ouf_udp.lot_link_class(visible_hash,part,source_class,relation_iri,target_class,links)
        select :h,:part,cast(x.a as uuid),x.iri,cast(x.b as uuid),x.n
        from unnest(cast(:a as text[]),cast(:iri as text[]),cast(:b as text[]),cast(:n as bigint[])) as x(a,iri,b,n)
        """).param("h",visible).param("part",part).param("a",texts(counted,l->l.getKey().source().toString()))
        .param("iri",texts(counted,l->l.getKey().iri())).param("b",texts(counted,l->l.getKey().target().toString()))
        .param("n",counted.stream().map(Map.Entry::getValue).toArray(Long[]::new)).update();
  }
  private static List<Integer> always(Set<List<Integer>> presences){
    var always=new TreeSet<>(presences.iterator().next());
    presences.forEach(always::retainAll);
    return List.copyOf(always);
  }
  private static <T> String[] texts(List<T> rows,Function<T,String> column){return rows.stream().map(column).toArray(String[]::new);}
  private static String array(List<Integer> places){return places.stream().map(String::valueOf).collect(Collectors.joining(",","{","}"));}

  /** The rows of every part become one for each class: a reader never pays for the number of parts. */
  static void close(JdbcClient db,String visible){
    db.sql("""
        with part as (delete from ouf_udp.lot_class where visible_hash=:h returning *),
        total as (select class,min(type_code) type_code,min(body::text)::jsonb body,sum(objects) objects,count(*) parts from part group by class),
        place as (select distinct class,p from part cross join lateral unnest(present) p),
        kept as (select class,p,count(*) parts from part cross join lateral unnest(always) p group by class,p)
        insert into ouf_udp.lot_class(visible_hash,part,class,type_code,body,objects,present,always)
        select :h,:part,t.class,t.type_code,t.body,t.objects,array(select p from place where place.class=t.class order by p),
          array(select p from kept where kept.class=t.class and kept.parts=t.parts order by p) from total t
        """).param("h",visible).param("part",ANY).update();
    db.sql("""
        with part as (delete from ouf_udp.lot_presence where visible_hash=:h returning *)
        insert into ouf_udp.lot_presence(visible_hash,part,class,present,objects)
        select :h,:part,class,present,sum(objects) from part group by class,present
        """).param("h",visible).param("part",ANY).update();
    db.sql("""
        with part as (delete from ouf_udp.lot_link_class where visible_hash=:h returning *)
        insert into ouf_udp.lot_link_class(visible_hash,part,source_class,relation_iri,target_class,links)
        select :h,:part,source_class,relation_iri,target_class,sum(links) from part group by source_class,relation_iri,target_class
        """).param("h",visible).param("part",ANY).update();
  }

  /** A waiting link that can end in another generation is found from there (V70). */
  static void waiting(JdbcClient db,String visible){
    db.sql("""
        insert into ouf_udp.lot_waiting(dependency_hash,visible_hash)
        select distinct coalesce(x.source_hash,x.target_hash),x.visible_hash from ouf_udp.lot_waiting_edge x
        where x.visible_hash=:h and coalesce(x.source_hash,x.target_hash) is not null and jsonb_array_length(x.requires)>0
        """).param("h",visible).update();
  }
}
