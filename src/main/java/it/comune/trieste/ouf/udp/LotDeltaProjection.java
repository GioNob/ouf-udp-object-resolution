package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/** Stable view of an isolated LotGraph. No attempt UUIDs or technical row offsets in C7. */
final class LotDeltaProjection {
  private final Map<String,String> names=new HashMap<>();
  private final Map<String,String> occurrences=new TreeMap<>();
  private final Map<String,String> lists=new HashMap<>();
  private final List<String> triples=new ArrayList<>();
  private final Map<String,String> checks=new TreeMap<>();

  private static String iri(String value){
    check(value.contains(":") && value.chars().noneMatch(c->c<=32 || "<>\"{}|^\\`".indexOf(c)>=0));
    return "<"+value+">";
  }
  private static String subject(String key){return iri("urn:ouf:"+key);}
  private String name(String id){return Objects.requireNonNull(names.get(id));}

  private void identities(JsonNode doc,List<LotGraph.Contribution> items,Map<Long,String> roots){
    Map<String,String> slots=new HashMap<>();
    Map<String,String> stable=new TreeMap<>();
    doc.get("stableKeys").fields().forEachRemaining(e->{
      var id=str(e.getValue(),"urban");
      check(id.equals(str(doc.get("bindings"),str(e.getValue(),"binding"))));
      check(names.put(id,e.getKey())==null);
      stable.put(e.getKey(),str(e.getValue(),"binding"));
    });
    for(var item:items){
      var pos=item.position();
      String slot=hash(List.of(roots.get(pos.ordinal()),item.type(),pos.node(),pos.step(),pos.indices()));
      String id=item.urban().toString();
      check(id.equals(str(doc.get("bindings"),item.binding())));
      check(slots.put(item.binding(),slot)==null);
      if(pos.step()==0)check(names.put(id,slot)==null);
    }
    check(slots.size()==doc.get("bindings").size());
    for(var item:items){
      var slot=slots.get(item.binding());
      var id=names.computeIfAbsent(item.urban().toString(),k->slot);
      check(occurrences.put(slot,id)==null);
    }
    stable.replaceAll((key,binding)->Objects.requireNonNull(slots.get(binding)));
    check(names.size()==doc.get("objects").size() && new HashSet<>(names.values()).size()==names.size());
    checks.put("stableKeys",hash(stable));
    checks.put("bindings",hash(occurrences));
  }

  private void nativeLists(JsonNode data){
    var normalized=new TreeMap<String,JsonNode>();
    for(boolean schemes:List.of(true,false)){
      data.fields().forEachRemaining(e->{
        ObjectNode item=e.getValue().deepCopy();
        if(schemes!="LIST".equals(str(item,"kind")))return;
        if(!schemes)item.put("scheme",Objects.requireNonNull(lists.get(str(item,"scheme"))));
        var key=hash(item);
        check(normalized.put(key,item)==null);
        lists.put(e.getKey(),key);
        var s=subject(key);
        triples.add(s+" <urn:ns:rdf:type> "+iri("urn:ns:"+str(item,"class"))+" .");
        if(schemes)triples.add(s+" <urn:ns:dcterms:identifier> "+item.get("identifier")+" .");
        else{
          triples.add(s+" <urn:ns:skos:inScheme> "+subject(str(item,"scheme"))+" .");
          triples.add(s+" <urn:ns:skos:notation> "+item.get("notation")+" .");
          triples.add(s+" <urn:ns:skos:prefLabel> "+item.at("/prefLabel/it")+"@it .");
        }
      });
    }
    checks.put("nativeLists",hash(normalized));
  }

  private static String point(JsonNode geometry){
    check("EPSG:4326".equals(str(geometry,"crs")) && "Point".equals(geometry.at("/geoJson/type").asText()));
    var xy=geometry.at("/geoJson/coordinates");
    check(xy.isArray() && xy.size()==2 && xy.get(0).isNumber() && xy.get(1).isNumber());
    return "POINT ("+xy.get(0).decimalValue().toPlainString()+" "+xy.get(1).decimalValue().toPlainString()+")";
  }

  private void objects(JsonNode doc,List<LotGraph.Contribution> items){
    var types=new TreeMap<String,List<String>>();
    var aggregates=new TreeMap<String,Integer>();
    var visibility=new TreeMap<String,JsonNode>();
    var objects=new TreeMap<String,Object>();
    var geometries=new TreeMap<String,String>();
    var lineage=new HashMap<String,LotGraph.Contribution>();
    for(var item:items)check(lineage.put(item.handoff(),item)==null);
    doc.get("objects").fields().forEachRemaining(e->{
      var obj=e.getValue();
      var origin=lineage.get(str(obj,"handoffId"));
      check(origin.urban().toString().equals(e.getKey()) && origin.payload().get("lineageId").equals(obj.get("lineageId"))
          && origin.payload().get("dataAccessLabels").equals(obj.get("labels")) && origin.type().equals(str(obj,"typeCode")));
      String id=name(e.getKey()),s=subject(id);
      types.computeIfAbsent(origin.type(),ignored->new ArrayList<>()).add(id);
      aggregates.merge(origin.type(),1,Integer::sum);
      visibility.put(id,obj.get("labels"));
      var properties=new TreeMap<String,Object>();
      objects.put(id,List.of(origin.type(),str(obj,"classIri"),obj.get("decimalLexemes"),properties));
      triples.add(s+" <urn:ns:rdf:type> "+iri(str(obj,"classIri"))+" .");
      obj.get("properties").fields().forEachRemaining(prop->{
        var v=prop.getValue();
        String key=prop.getKey(),term;
        if(v.has("localConcept")){
          term=subject(Objects.requireNonNull(lists.get(str(v,"localConcept"))));
          properties.put(key,term);
        }else if(v.has("geoJson")){
          var geo=doc.get("geometries").get(hash(List.of(e.getKey(),key)));
          check(v.equals(geo));
          geometries.put(hash(List.of(id,key)),point(geo));
          properties.put(key,point(v));
          term="\""+point(v)+"\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
        }else{
          JsonNode lexeme=obj.get("decimalLexemes").path(key);
          String type=str(doc.get("datatypes"),key);
          check(v.isTextual());
          properties.put(key,v);
          term=type.endsWith("#anyURI")?iri(v.textValue()):(lexeme.isMissingNode()?v:lexeme)+"^^"+iri(type);
        }
        triples.add(s+" "+iri(key)+" "+term+" .");
      });
    });
    check(geometries.size()==doc.get("geometries").size());
    check(hash(aggregates).equals(hash(doc.get("aggregates"))));
    check(doc.get("typeIndex").size()==types.size());
    types.forEach((type,expected)->{
      var actual=new ArrayList<String>();
      for(var id:doc.get("typeIndex").get(type))actual.add(name(id.textValue()));
      Collections.sort(actual);
      Collections.sort(expected);
      check(actual.equals(expected));
    });
    checks.put("geometries",hash(geometries));
    checks.put("objects",hash(objects));
    checks.put("typeIndex",hash(types));
    checks.put("aggregates",hash(aggregates));
    checks.put("visibility",hash(visibility));
    checks.put("datatypes",hash(doc.get("datatypes")));
  }

  private void edges(JsonNode doc,List<LotDeltaGraph.External> external){
    var dependencies=new TreeMap<String,String>();
    for(var target:external){
      var id=target.urban().toString();
      if(!doc.get("dependencies").has(id))continue;
      check(target.visible().equals(str(doc.get("dependencies"),id)) && names.put(id,target.key())==null);
      check(dependencies.put(target.key(),target.visible())==null);
    }
    check(dependencies.size()==doc.get("dependencies").size());
    checks.put("dependencies",hash(dependencies));
    var expectedInverse=new HashSet<List<String>>();
    for(String field:List.of("edges","inverse")){
      var sorted=new ArrayList<String>();
      for(var edge:doc.get(field)){
        check(edge.isArray() && edge.size()==3);
        String from=name(edge.get(0).textValue()),to=name(edge.get(2).textValue()),relation=iri(edge.get(1).textValue());
        if("edges".equals(field))check(expectedInverse.add(List.of(to,relation,from)));
        else check(expectedInverse.remove(List.of(from,relation,to)));
        String line=subject(from)+" "+relation+" "+subject(to)+" .";
        sorted.add(line);
      }
      Collections.sort(sorted);
      checks.put(field,hash(sorted));
      if("edges".equals(field))triples.addAll(sorted);
    }
    check(expectedInverse.isEmpty());
  }

  static Map<String,String> project(JsonNode doc,List<LotGraph.Contribution> items,Map<Long,String> roots,
                                    List<LotDeltaGraph.External> external){
    var view=new LotDeltaProjection();
    view.identities(doc,items,roots);
    view.nativeLists(doc.get("nativeLists"));
    view.objects(doc,items);
    view.edges(doc,external);
    Collections.sort(view.triples);
    view.checks.put("graphHash",hash(view.triples));
    return view.checks;
  }
}
