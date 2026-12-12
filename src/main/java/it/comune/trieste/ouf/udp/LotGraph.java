package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/** One isolated partition. No writes to the live materializers while evaluating the lot. */
final class LotGraph {
  record Contribution(UUID urban,JsonNode payload,JsonNode record){
    String type(){return str(payload.get("sourceIdentity"),"typeCode");}
    String sourceObject(){return str(payload.get("sourceIdentity"),"sourceObjectId");}
    String handoff(){return str(payload,"handoffId");}
    String binding(){return hash(List.of(type(),sourceObject()));}
    boolean deleted(){return !"UPSERT".equals(str(payload,"operation"));}
  }
  static final class Unresolved extends RuntimeException {
    Unresolved(String reason){super(reason);}
  }
  record Key(String type,String classIri,String scope,List<JsonNode> parts){}
  static UUID resolve(Map<Key,Set<UUID>> candidates,Key key){
    var matches=candidates.getOrDefault(key,Set.of());
    if(matches.isEmpty())throw new Unresolved("NO_MATCH");
    if(matches.size()!=1)throw new Unresolved("MULTIPLE_MATCHES");
    return matches.iterator().next();
  }

  private final JsonNode bundle;
  private final JsonNode event;
  private final Map<String,JsonNode> nodes,projections,fields,maps;
  private final Map<String,Map<String,Contribution>> rows=new LinkedHashMap<>();
  private final Map<Key,Set<UUID>> keys=new HashMap<>();
  private final Map<String,Map<String,String>> stableKeys=new TreeMap<>();
  private final JsonNode base;
  private final Map<String,String> projectionTypes=new HashMap<>();
  private final Map<String,JsonNode> objects=new TreeMap<>();
  private final Map<String,UUID> bindings=new TreeMap<>();
  private final Map<String,List<String>> types=new TreeMap<>();
  private final Map<String,JsonNode> geometries=new TreeMap<>();
  private final Map<String,JsonNode> localLists=new TreeMap<>();
  private final Map<String,Long> counts=new TreeMap<>();
  private final Map<String,Long> unresolved=new HashMap<>();
  private final Map<String,Set<String>> residuals=new HashMap<>();
  private final Map<String,Map<String,Long>> observations=new HashMap<>();
  private final Map<String,Long> representedValues=new HashMap<>();
  private final Set<List<String>> edges=new LinkedHashSet<>();
  private final Set<List<String>> inverse=new LinkedHashSet<>();
  private final Set<String> triples=new TreeSet<>();
  private final Set<String> expected=new TreeSet<>();

  LotGraph(JsonNode bundle,JsonNode event){this(bundle,event,JSON.createObjectNode());}

  LotGraph(JsonNode bundle,JsonNode event,JsonNode base){
    this.base=base;
    this.bundle=bundle;
    this.event=event;
    projections=index(bundle.get("projections"),"typeCode");
    fields=index(bundle.get("include"),"field");
    maps=index(bundle.get("valueMaps"),"valueMapRef");
    nodes=index(bundle.get("nodes"),"id");
    for(var p:projections.values())projectionTypes.put(str(p,"node")+":"+p.get("step"),str(p,"typeCode"));
  }

  private JsonNode raw(JsonNode row,String field){
    var cell=field.startsWith("/")?row.at(field):row.path(field);
    return cell.isTextual()?JSON.getNodeFactory().textNode(ValueWhitespace.trim(cell.asText())):cell;
  }
  private List<JsonNode> parts(JsonNode row,JsonNode names,boolean optional){
    var values=new ArrayList<JsonNode>();
    for(var field:names){
      var v=raw(row,field.asText());
      if(v.isMissingNode() || v.isNull() || v.isTextual() && v.asText().isEmpty())continue;
      check(v.isValueNode());
      values.add(v);
    }
    check(values.size()==names.size() || optional && values.isEmpty());
    return List.copyOf(values);
  }
  private Key key(JsonNode projection,JsonNode hop,JsonNode row){
    var values=parts(row,hop.get("key"),hop.path("optionalKey").asBoolean());
    if(values.isEmpty())return null;
    return new Key(str(projection,"typeCode"),str(projection,"classIri"),
        hop.path("identityScope").asText(str(projection,"node")),values);
  }

  private JsonNode group(JsonNode record){
    JsonNode matched=null,residual=null;
    for(var g:bundle.get("groups")){
      if(g.get("when").isEmpty()){
        check(residual==null);
        residual=g;
        continue;
      }
      boolean fits=true;
      for(var condition:g.get("when")){
        var v=raw(record,str(condition,"field"));
        boolean included=false;
        for(var allowed:condition.get("in"))included|=allowed.equals(v);
        fits&=included;
      }
      if(fits){
        check(matched==null);
        matched=g;
      }
    }
    var selected=matched==null?residual:matched;
    check(selected!=null && "INCLUDE".equals(str(selected,"action")));
    return selected;
  }

  // Only an explicitly scoped key, re-attested on this publication, can cross the lot boundary.
  Contribution reconcile(Contribution c){
    var p=projections.get(c.type());
    if(c.deleted() || !"CANONICAL_KEY".equals(str(p,"resolutionStrategy")))return c;
    var step=nodes.get(str(p,"node")).get("path").get(p.get("step").intValue()-1);
    var k=key(p,step,c.record());
    if(k==null || !step.has("identityScope"))return c;
    String digest=hash(List.of(k.type(),k.classIri(),k.scope(),k.parts()));
    var saved=base.path("stableKeys").path(digest);
    UUID urban=c.urban();
    if(saved.isObject()){
      if(!c.binding().equals(str(saved,"binding")))throw new Unresolved("MULTIPLE_MATCHES");
      urban=UUID.fromString(str(saved,"urban"));
    }
    if(stableKeys.put(digest,Map.of("binding",c.binding(),"urban",urban.toString()))!=null)
      throw new Unresolved("MULTIPLE_MATCHES");
    return new Contribution(urban,c.payload(),c.record());
  }

  private String terminal(String node){
    return projectionTypes.get(node+":"+(nodes.containsKey(node)?nodes.get(node).get("path").size():0));
  }
  private String localIdentity(JsonNode leaf,JsonNode row){
    var spec=leaf.get("nativeList");
    boolean list="LIST".equals(str(spec,"kind"));
    var producer=list?leaf:fields.get(str(spec,"listField"));
    check(producer!=null && "LIST".equals(producer.at("/nativeList/kind").asText()));
    var id=producer.get("nativeList");
    var name=raw(row,str(producer,"field"));
    check(name.isTextual() && !name.asText().isEmpty());
    var namespace=id.has("scope")?List.of("SCOPE",str(id,"scope")):List.of("FIELD",str(producer,"field"));
    String scheme=hash(List.of(event.get("lot"),bundle.at("/source/unitProfileRef"),namespace,name));
    localLists.put(scheme,JSON.valueToTree(Map.of("kind","LIST","identifier",name)));
    if(list)return scheme;
    var code=raw(row,str(leaf,"field"));
    check(code.isTextual() && !code.asText().isEmpty());
    String concept=hash(List.of(scheme,code));
    localLists.put(concept,JSON.valueToTree(Map.of("kind","CONCEPT","scheme",scheme,"notation",code)));
    return concept;
  }

  private static String transform(String input,JsonNode operations){
    String value=input;
    for(var operation:operations){
      String name=operation.asText();
      var buffer=new StringBuilder();
      boolean space=false;
      for(int i=0;i<value.length();i++){
        char ch=value.charAt(i);
        switch(name){
          case "SPACES_V1" -> {
            if(ValueWhitespace.contains(ch)){space=buffer.length()>0;continue;}
            if(space)buffer.append(' ');
            space=false;
          }
          case "LOWER_ASCII_V1" -> {if(ch>='A' && ch<='Z')ch+=32;}
          case "UPPER_ASCII_V1" -> {if(ch>='a' && ch<='z')ch-=32;}
          default -> throw invalid();
        }
        buffer.append(ch);
      }
      value=buffer.toString();
    }
    return value;
  }

  private static void decimal(String reader,String raw,JsonNode actual){
    check(actual.isTextual());
    String value=reader.equals("DECIMAL_COMMA_V1")?raw.replace(',','.'):raw;
    if(reader.equals("DECIMAL_COMMA_V1"))check(raw.indexOf('.')<0);
    check(value.matches("[+-]?[0-9]+([.][0-9]+)?"));
    var number=new java.math.BigDecimal(value).stripTrailingZeros();
    check(number.scale()<=18 && number.precision()+Math.max(0,-number.scale())<=38
        && number.toPlainString().equals(actual.asText()));
  }

  private void properties(Contribution c,String id){
    var actual=c.payload().path("canonicalPayload");
    check(actual.isObject());
    var accepted=JSON.createObjectNode();
    var allowed=new HashSet<String>();
    for(var leaf:fields.values()){
      var target=leaf.get("target");
      if(!c.type().equals(terminal(str(target,"node"))))continue;
      String iri=str(target,"propertyIri"),field=str(leaf,"field"),reader=str(leaf,"reader");
      check(allowed.add(iri));
      var value=actual.get(iri);
      var original=raw(c.record(),field);
      boolean missing=original.isMissingNode() || original.isNull() || original.isTextual() && original.asText().isEmpty();
      if(!missing)observations.computeIfAbsent(field,k->new HashMap<>()).merge(hash(original),1L,Long::sum);
      if(value!=null)representedValues.merge(field,1L,Long::sum);
      if(!leaf.has("constructor") && missing)check(value==null);
      if(reader.startsWith("VALUE_MAP_")){
        if(!missing)check(original.isTextual());
        var mapping=maps.get(str(leaf,"valueMapRef"));
        check(mapping!=null);
        var entry=index(mapping.at("/definition/entries"),"code").get(original.asText());
        if(original.isMissingNode() || original.isNull() || original.asText().isEmpty())check(value==null);
        else if(entry==null){
          check("VALUE_MAP_V2".equals(reader) && value==null);
          unresolved.merge(field,1L,Long::sum);
          residuals.computeIfAbsent(field,k->new TreeSet<>()).add(original.asText());
        }else check(entry.get("concept").equals(value));
      }else if(leaf.has("nativeList")){
        check(missing==(value==null));
        if(value!=null){
          check(value.isTextual() && value.equals(original));
          String key=localIdentity(leaf,c.record());
          if("LIST".equals(leaf.at("/nativeList/kind").asText()))continue;
          value=JSON.valueToTree(Map.of("localConcept",key));
        }
      }else if("CONCEPT".equals(str(target,"role")))throw invalid();
      if("IDENTITY".equals(str(target,"role")))check(value!=null && !value.isNull() && !value.asText().isBlank());
      if("IDENTITY".equals(reader) && !leaf.has("constructor") && !leaf.has("transformations")
          && !missing && original.isTextual())check(value!=null);
      if(value==null)continue;
      check(!value.isNull());
      if("IDENTITY".equals(reader) && original.isTextual() && !leaf.has("nativeList")
          && !leaf.has("constructor") && !leaf.has("transformations"))
        check(value.equals(original) || value.equals(field.startsWith("/")?c.record().at(field):c.record().path(field)));
      if(!leaf.has("constructor") && !leaf.has("nativeList")){
        if(leaf.has("transformations") && "IDENTITY".equals(reader))
          check(original.isTextual() && value.isTextual()
              && transform(original.asText(),leaf.get("transformations")).equals(value.asText()));
        if(Set.of("DECIMAL_COMMA_V1","DECIMAL_DOT_V1").contains(reader))
          decimal(reader,original.has("decimal")?original.get("decimal").asText():original.asText(),value);
      }
      if(value.has("geoJson"))geometries.put(hash(List.of(id,iri)),value);
      expected.add(hash(List.of(id,iri,value)));
      accepted.set(iri,value);
    }
    actual.fieldNames().forEachRemaining(k->check(allowed.contains(k)));
    accepted.fields().forEachRemaining(e->check(triples.add(hash(List.of(id,e.getKey(),e.getValue())))));
    var classIri=c.type().equals(terminal("record"))?group(c.record()).get("classIri"):projections.get(c.type()).get("classIri");
    check(objects.put(id,JSON.valueToTree(Map.of("typeCode",c.type(),"classIri",classIri,
        "properties",accepted,"handoffId",c.handoff(),"lineageId",c.payload().get("lineageId"),
        "labels",c.payload().get("dataAccessLabels"))))==null);
    types.computeIfAbsent(c.type(),ignored->new ArrayList<>()).add(id);
    counts.merge(c.type(),1L,Long::sum);
  }

  private void link(Contribution parent,Contribution child,JsonNode p,JsonNode step){
    if(parent==null)throw new Unresolved("NO_MATCH");
    var k=key(p,step,parent.record());
    UUID target=k==null?(child==null?null:child.urban()):resolve(keys,k);
    if(target==null && step.path("optionalKey").asBoolean()){
      // No entity is expected for an empty optional branch.
      boolean content=fields.values().stream().filter(l->p.get("node").equals(l.at("/target/node"))).anyMatch(l->{
        var v=raw(parent.record(),str(l,"field"));
        return !v.isMissingNode() && !v.isNull() && !v.asText().isEmpty();
      });
      if(!content)return;
    }
    if(target==null)throw new Unresolved("NO_MATCH");
    check(child==null || target.equals(child.urban()));
    String a=parent.urban().toString(),b=target.toString(),iri=str(step,"propertyIri");
    boolean forward="FORWARD".equals(str(step,"direction"));
    String from=forward?a:b,to=forward?b:a;
    check(!from.equals(to) && objects.containsKey(from) && objects.containsKey(to));
    var edge=List.of(from,iri,to);
    expected.add(hash(edge));
    check(edges.add(edge) && inverse.add(List.of(to,iri,from)));
  }

  ObjectNode build(List<Contribution> input){
    check("COMPLETE".equals(str(event,"status")) && event.get("handoffCount").longValue()==input.size());
    // A flat or partial delta cannot certify a complete replacement generation.
    check("FULL_SNAPSHOT".equals(str(bundle,"changeRepresentationProfile")));
    var identities=new HashSet<String>();
    var seen=new HashSet<String>();
    var lineages=new HashSet<String>();
    for(var c:input){
      check(seen.add(c.binding()));
      lineages.add(str(c.payload(),"lineageId"));
      var p=projections.get(c.type());
      check(p!=null);
      if(c.deleted())continue;
      check(c.record().isObject());
      check(bindings.put(c.binding(),c.urban())==null);
      properties(c,c.urban().toString());
      String row=hash(c.record());
      var contributors=rows.computeIfAbsent(row,ignored->new HashMap<>());
      if(contributors.put(c.type(),c)!=null)throw new Unresolved("MULTIPLE_MATCHES");
      if("CANONICAL_KEY".equals(str(p,"resolutionStrategy"))){
        var step=nodes.get(str(p,"node")).get("path").get(p.get("step").intValue()-1);
        var k=key(p,step,c.record());
        if(k!=null)keys.computeIfAbsent(k,ignored->new HashSet<>()).add(c.urban());
      }
    }
    String root=terminal("record");
    long deleted=input.stream().filter(c->c.deleted() && root.equals(c.type())).count();
    check(rows.size()+deleted==event.get("represented").longValue());
    for(var row:rows.values()){
      var record=row.get(root);
      if(record==null)throw new Unresolved("NO_MATCH");
      var group=group(record.record());
      if(!group.get("key").isEmpty())check(identities.add(hash(List.of(group.get("id"),group.get("scope"),
          group.get("classIri"),parts(record.record(),group.get("key"),false)))));
      for(var p:projections.values()){
        String node=str(p,"node");
        int step=p.get("step").intValue();
        var child=row.get(str(p,"typeCode"));
        if(step==0){check(child!=null);continue;}
        var n=nodes.get(node);
        check(n.path("portion").asText().isEmpty());
        String parent=step==1?terminal(str(n,"parent")):projectionTypes.get(node+":"+(step-1));
        var hop=n.get("path").get(step-1);
        check(!hop.has("recordGroup"));
        link(row.get(parent),child,p,hop);
      }
    }
    for(var edge:edges)check(triples.add(hash(edge)));
    check(triples.equals(expected) && bindings.size()==objects.size());
    for(var r:event.get("reviews")){
      check(lineages.contains(str(r,"lineageId")));
      var codes=residuals.get(str(r,"field"));
      if(codes!=null)check(hash(codes).equals(str(r,"distinctHash")));
    }
    for(var metric:event.get("measures")){
      String f=str(metric,"field");
      var leaf=fields.get(f);
      if(!leaf.has("constructor") && !leaf.has("transformations") && deleted==0){
        check(representedValues.getOrDefault(f,0L)==metric.at("/coverage/matchedRows").longValue());
        if(Set.of("IDENTITY","VALUE_MAP_V2").contains(str(leaf,"reader"))){
          var distribution=observations.getOrDefault(f,Map.of());
          check(distribution.size()==metric.get("distribution").size());
          for(var bucket:metric.get("distribution"))
            check(distribution.getOrDefault(str(bucket,"bucketHash"),0L)==bucket.get("count").longValue());
        }
      }
      if("VALUE_MAP_V2".equals(str(fields.get(f),"reader")))
        check(unresolved.getOrDefault(f,0L)==metric.at("/coverage/unmatchedRows").longValue());
    }
    var proofs=new TreeMap<String,String>();
    for(var rule:bundle.get("obligations")){
      if(!"UDP".equals(str(rule,"owner")))continue;
      switch(str(rule,"code")){
        case "GRAPH_RECONCILIATION" -> check("GRAPH".equals(str(rule,"phase")));
        case "KEEP_OCCURRENCES" -> check(objects.size()+input.stream().filter(Contribution::deleted).count()==input.size());
        default -> throw new Unresolved("UNKNOWN_OBLIGATION");
      }
      proofs.put(hash(rule),hash(List.of(event.get("outcomeHash"),triples,bindings)));
    }
    return JSON.valueToTree(Map.of("objects",objects,"bindings",bindings,"typeIndex",types,"edges",edges,
        "inverse",inverse,"geometries",geometries,"aggregates",counts,"proofs",proofs,"nativeLists",localLists,"stableKeys",stableKeys));
  }
}
