package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.LocalDate;
import java.util.*;
import ouf.codelist.bounds.CellBounds;
import ouf.codelist.v3.*;
import ouf.codelist.v3.Projection.*;

/** One projection per verified rule. Cache decisions only, never the issuer's ordering of originals. */
final class CodelistV3 {
  private static final byte[] LISTS=lists();
  private static final G14.Tables TABLES=G14.tables(LISTS);
  private static byte[] lists(){
    try(var in=CodelistV3.class.getResourceAsStream("/contracts/ouf.codelist.v3/g14.txt")){
      return Objects.requireNonNull(in).readAllBytes();
    }catch(java.io.IOException bad){throw invalid();}
  }

  private static List<String> list(JsonNode values) {
    var result=new ArrayList<String>();
    for (var value:values) result.add(value.textValue());
    return result;
  }

  private static IdentifierType type(JsonNode t) {
    return new IdentifierType(t.path("predicate").textValue(),t.path("value").textValue(),
        t.path("language").textValue(),t.path("datatype").textValue());
  }

  private static LocalDate date(JsonNode value){
    return value.isNull()?null:LocalDate.parse(value.textValue());
  }
  private static RowIndex.Period period(JsonNode interval){
    return new RowIndex.Period(date(interval.get("from")),date(interval.get("until")));
  }

  private static Item item(CodelistV2Index.Concept entry,boolean required) {
    var c=entry.data();
    var labels=new ArrayList<Label>();
    for (var l:c.get("labels")) labels.add(new Label(l.get("kind").asText(),l.get("language").textValue(),l.get("value").asText()));
    var ids=new ArrayList<Identifier>();
    for (var id:c.get("identifiers")) ids.add(new Identifier(type(id.get("identifierType")),id.get("value").asText()));
    var time=entry.interval()!=null?period(entry.interval()):
        !required && c.get("intervals").isEmpty()?new RowIndex.Period(null,null):null;
    return new Item(entry.iri(),list(c.get("types")),list(c.get("branches")),list(c.get("levels")),
        list(c.get("notations")),ids,labels,list(c.path("parents")),time);
  }

  private final List<RowIndex.Concept> concepts;
  private final List<RowIndex.Route> routes;
  private final RowIndex.Period range;
  private final Set<String> optional;
  private final String primary;
  private RowIndex index;
  private CellBounds bounds;
  int builds;
  private final Map<Map<String,JsonNode>,RowIndex.Outcome> decisions=new LinkedHashMap<>(128,.75f,true){
    protected boolean removeEldestEntry(Map.Entry<Map<String,JsonNode>,RowIndex.Outcome> e){return size()>100000;}
  };

  CodelistV3(JsonNode rule,Collection<CodelistV2Index.Concept> entries,Set<String> optional){
    this.optional=Set.copyOf(optional);
    primary=str(rule,"field");
    var validity=rule.get("validity");
    range=period(validity);
    var filters=new ArrayList<Filter>();
    for (var r:rule.get("routes")) {
      String field=r.get("field").asText();
      var route=new RowIndex.Route(field,RowIndex.Criterion.valueOf(r.get("criterion").asText()),list(r.get("placeholders")));
      filters.add(new Filter(route,type(r.path("identifierType")),list(r.at("/labelPolicy/languages")),list(r.at("/labelPolicy/kinds"))));
    }
    routes=filters.stream().map(Filter::route).toList();
    var t=rule.get("target");
    var target=new Target(t.get("rangeIri").asText(),t.get("branchIri").textValue(),t.get("level").textValue());
    boolean required=validity.get("requireInterval").asBoolean();
    concepts=Projection.project(target,filters,entries.stream().map(e->item(e,required)).toList());
  }

  synchronized int cached(){return decisions.size();}

  synchronized void resolve(ObjectNode out,Map<String,JsonNode> tuple,String raw){
    if(!CodelistV2Index.date(raw)){
      out.put("class","NEGATIVE").put("reason",raw==null || raw.isEmpty()?"REFERENCE_DATE_MISSING":"REFERENCE_DATE_INVALID");
      return;
    }
    out.put("referenceDate",raw);
    var outcome=decisions.computeIfAbsent(tuple,key->{
      var day=LocalDate.parse(raw);
      var originals=new HashMap<String,String>();
      key.forEach((field,value)->originals.put(field,value.textValue()));
      try{
        if(index==null || !index.covers(day)){
          builds++;
          index=new RowIndex(TABLES,primary,routes,optional,range,concepts,day);
        }
        return index.resolve(originals,day);
      }catch(IllegalArgumentException stop){
        if(!CellBounds.limit(stop))throw stop;
        if(bounds==null)bounds=new CellBounds(TABLES,LISTS,primary,routes,range,concepts);
        return bounds.resolve(originals,day);
      }
    });
    var result=outcome.result();
    out.put("class",result.kind().name()).put("reason",result.reason().name());
    out.set("routesUsed",JSON.valueToTree(outcome.routesUsed()));
    if(result.kind()==G14.Kind.DOUBT)out.set("alternatives",JSON.valueToTree(result.alternatives()));
    if(result.iri()!=null)out.put("iri",result.iri());
  }
}
