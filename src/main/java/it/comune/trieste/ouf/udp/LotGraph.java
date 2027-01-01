package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.udp.Digests.Digest;
import java.util.*;

/**
 * One isolated partition. No writes to the live materializers while evaluating the lot.
 * A grouped lot is evaluated in parts, each with all the elements of its rows: what crosses the rows is in LotIndex, and
 * one more graph adds up the parts and proves the outcome of the whole.
 */
final class LotGraph {
  record Contribution(UUID urban,JsonNode payload,JsonNode record,LotLifecycle.Decision decision){
    Contribution(UUID urban,JsonNode payload,JsonNode record){this(urban,payload,record,null);}
    boolean excluded(){return decision!=null && !decision.show();}
    JsonNode labels(){
      var own=payload.get("dataAccessLabels");
      if(decision==null || position().step()!=0 || decision.labels().equals(own))return own;
      var required=new LinkedHashSet<JsonNode>();
      decision.labels().forEach(required::add);
      own.forEach(required::add);
      return JSON.valueToTree(required);
    }
    Contribution resolved(UUID id){return new Contribution(id,payload,record,decision);}
    String type(){return str(payload.get("sourceIdentity"),"typeCode");}
    String sourceObject(){return str(payload.get("sourceIdentity"),"sourceObjectId");}
    String handoff(){return str(payload,"handoffId");}
    String binding(){return hash(List.of(type(),sourceObject()));}
    LotOccurrence position(){return LotOccurrence.parse(payload);}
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
  private final Map<String,Map<Slot,Contribution>> rows=new LinkedHashMap<>();
  record Slot(String type,List<Integer> indices){}
  record External(UUID urban,String visible){}
  private final Map<String,List<External>> available=new HashMap<>();
  private final Map<String,String> dependencies=new TreeMap<>();
  private final Set<String> missingLists=new HashSet<>();
  private final boolean csv;
  private final Map<String,Set<String>> textKeys=new HashMap<>();
  private final boolean scopedInputs;
  private final CsvLocalKey.Index local;
  private final Map<String,JsonNode> csvReviews;
  private final Map<String,NativeReview> nativeReviews=new HashMap<>();
  private final Map<List<String>,Long> warnings=new HashMap<>();
  private final Map<String,Set<String>> reviewLineages=new HashMap<>();
  private final Map<String,Set<String>> listValues=new HashMap<>(),listLineages=new HashMap<>();
  private final Map<String,Digests> unmatchedValues=new HashMap<>();
  private final Map<String,Long> unmatchedRows=new HashMap<>();
  private final JsonNode csvColumns;
  /** Null when this graph holds the whole lot. */
  private final LotIndex lot;
  private final Map<String,JsonNode> conceptStates=new HashMap<>();

  void available(String digest,UUID id,String visible){
    available.computeIfAbsent(digest,k->new ArrayList<>()).add(new External(id,visible));
  }
  private static String digest(Key k){return hash(List.of(k.type(),k.classIri(),k.scope(),k.parts()));}

  private final Map<Key,Set<UUID>> keys=new HashMap<>();
  private final Map<String,Map<String,String>> stableKeys=new TreeMap<>();
  private final JsonNode base;
  private final Map<String,String> projectionTypes=new HashMap<>();
  private final Map<String,JsonNode> objects=new TreeMap<>();
  private final Map<String,Long> ambiguousRows=new HashMap<>();
  private final Map<String,Digests> ambiguousCodes=new HashMap<>();
  private final Digests pendingCodes=new Digests(0);
  // The original values of a field and the concept found for them, both as digests.
  private final Map<String,Digests> conceptsByTuple=new HashMap<>();
  private long pendingOccurrences;
  private final Map<String,UUID> bindings=new TreeMap<>();
  private final Map<String,List<String>> types=new TreeMap<>();
  private final Map<String,JsonNode> geometries=new TreeMap<>();
  private final Map<String,JsonNode> localLists=new TreeMap<>();
  private final Map<String,Long> counts=new TreeMap<>();
  private final Map<String,Long> unresolved=new HashMap<>();
  private final Map<String,Set<String>> residuals=new HashMap<>();
  private final Map<String,Digests> observations=new HashMap<>();
  private final Map<String,Long> missingCells=new HashMap<>();
  // The place of each class in KINDS, from 1.
  private static final List<String> KINDS=List.of("positive","negative","doubt","missing");
  private final Map<String,Digests> classes=new HashMap<>();
  private final Map<String,Map<String,Long>> frequencies=new HashMap<>();

  private void observeClass(String field,String bucket,String kind){
    int place=KINDS.indexOf(kind)+1;
    check(place>0);
    observeClass(field,Digest.of(bucket),place);
    frequencies.computeIfAbsent(field,k->new HashMap<>()).merge(kind,1L,Long::sum);
  }

  private void observeClass(String field,Digest bucket,long place){
    classes.computeIfAbsent(field,k->new Digests(1)).update(bucket,(table,at)->{
      check(table[at]==0 || table[at]==place);
      table[at]=place;
    });
  }
  private static void add(Map<String,Digests> to,String field,String bucket){
    to.computeIfAbsent(field,k->new Digests(0)).add(Digest.of(bucket));
  }
  private void observe(String field,String bucket){
    observations.computeIfAbsent(field,k->new Digests(1)).count(Digest.of(bucket),1);
  }
  private void concept(String field,Digest bucket,Digest concept){
    var before=new Digest[]{concept};
    conceptsByTuple.computeIfAbsent(field,k->new Digests(2)).update(bucket,(table,at)->{
      if(table[at]!=0 || table[at+1]!=0)before[0]=new Digest(table[at],table[at+1]);
      else{
        table[at]=concept.high();
        table[at+1]=concept.low();
      }
    });
    if(!before[0].equals(concept))unmatchedValues.computeIfAbsent(field,k->new Digests(0)).add(bucket);
  }

  private void pending(String field,String iri,Object tuple){
    warning(field,"DOUBT");
    pendingOccurrences++;
    pendingCodes.add(Digest.of(hash(List.of(field,iri,tuple))));
  }

  // The outcome counts every cell of the row, also when its node has no content and is not sent.
  private void unsent(JsonNode row,String node,List<Integer> indices){
    for(var leaf:fields.values()){
      if(!node.equals(str(leaf.get("target"),"node")) || !CodelistV2.leaf(leaf))continue;
      String field=str(leaf,"field");
      if(!CodelistV2.v3Leaf(leaf)){
        if(CodelistPendingService.missing(cell(row,field,indices)))missingCells.merge(field,1L,Long::sum);
        continue;
      }
      var originals=CodelistPendingService.originals(leaf,row,indices,csv);
      var proof=readers.get(field).resolveV2(originals);
      check(!proof.has("iri"));
      var tuple=CodelistV2.originals(originals);
      boolean missing=CodelistV2.fieldMissing(proof);
      observeClass(field,hash(tuple),missing?"missing":str(proof,"class").toLowerCase(Locale.ROOT));
      if("DOUBT".equals(str(proof,"class")))pending(field,str(leaf.get("target"),"propertyIri"),tuple);
    }
  }

  private Map<String,CodelistValueVerifier> readers=Map.of();

  private void verifyClasses(String field,JsonNode metric){
    var distinct=new long[KINDS.size()+1];
    var tuples=classes.get(field);
    if(tuples!=null)tuples.each((bucket,table,at)->distinct[(int)table[at]]++);
    var rows=frequencies.getOrDefault(field,Map.of());
    var summary=metric.path("summary");
    for(String kind:KINDS){
      check(summary.path("rows").path(kind).asLong(-1)==rows.getOrDefault(kind,0L));
      check(summary.path("distinct").path(kind).asLong(-1)==distinct[KINDS.indexOf(kind)+1]);
    }
    LotContract.verifySummary(metric,warnings.getOrDefault(List.of(field,"DOUBT"),0L));
    long declared=0;
    for(var anomaly:event.path("anomalies"))
      if(field.equals(str(anomaly,"field")) && "DOUBT".equals(str(anomaly,"code")))declared+=anomaly.path("count").asLong();
    check(declared==rows.getOrDefault("doubt",0L));
  }

  private final Map<String,Long> representedValues=new HashMap<>();
  private final Set<List<String>> edges=new LinkedHashSet<>();
  private final List<Object> suspendedEdges=new ArrayList<>();
  // An unmatched recordGroup is a reference, never a new object or a traversable edge.
  private final boolean hasCodes;
  boolean versioned;
  private final Set<String> openAliases=new HashSet<>();
  private final com.fasterxml.jackson.databind.node.ArrayNode openLinks=JSON.createArrayNode();
  private boolean partHasOpenLinks;

  private boolean openAlias(Contribution c){
    return !openAliases.isEmpty() && openAliases.contains(c.handoff());
  }
  private final Set<List<String>> inverse=new LinkedHashSet<>();
  private final Set<String> triples=new TreeSet<>();
  private final Set<String> expected=new TreeSet<>();

  LotGraph(JsonNode bundle,JsonNode event){this(bundle,event,JSON.createObjectNode());}

  LotGraph(JsonNode bundle,JsonNode event,JsonNode base){
    this(bundle,event,base,JSON.createObjectNode());
  }

  LotGraph(JsonNode bundle,JsonNode event,JsonNode base,JsonNode csvColumns){
    this(bundle,event,base,csvColumns,null);
  }

  LotGraph(JsonNode bundle,JsonNode event,JsonNode base,JsonNode csvColumns,LotIndex lot){
    this(bundle,event,base,csvColumns,lot,false);
  }

  /** @param missing some rows of an interface are not shown: a reference to them stays open, as for the held rows of a file */
  LotGraph(JsonNode bundle,JsonNode event,JsonNode base,JsonNode csvColumns,LotIndex lot,boolean missing){
    this.lot=lot;
    this.csvColumns=csvColumns;
    this.base=base;
    csv="CSV".equals(bundle.at("/source/mode").asText());
    hasCodes=lot==null?missing || csv && LotOccurrence.hasCodes(event):lot.hasCodes;
    local=CsvLocalKey.present(bundle)?new CsvLocalKey.Index():null;
    csvReviews=csv?index(event.path("reviews"),"field"):Map.of();
    this.bundle=bundle;
    this.event=event;
    projections=index(bundle.get("projections"),"typeCode");
    fields=index(bundle.get("include"),"field");
    scopedInputs=csv && CsvColumnAccess.enabled(bundle) && CsvColumnAccess.repeated(bundle);
    maps=index(bundle.get("valueMaps"),"valueMapRef");
    nodes=index(bundle.get("nodes"),"id");
    for(var p:projections.values())projectionTypes.put(str(p,"node")+":"+p.get("step"),str(p,"typeCode"));
    if(csv){
      for(var group:bundle.path("groups"))textKeys(group);
      for(var node:nodes.values())for(var hop:node.path("path"))textKeys(hop);
    }
  }

  private void textKeys(JsonNode spec){
    for(var key:spec.path("key")){
      var leaf=fields.get(key.asText());
      if(leaf==null || !"IDENTITY".equals(str(leaf,"reader")))continue;
      var target=leaf.get("target");
      if(target.hasNonNull("propertyIri"))textKeys.computeIfAbsent(terminal(str(target,"node")),ignored->new HashSet<>())
          .add(str(target,"propertyIri"));
    }
  }

  // An alias must agree with the owner on every property. Compare key cells as keys,
  // leaving the owner's projection and all non-key values untouched.
  private JsonNode comparable(String type,JsonNode properties){
    var keys=textKeys.get(type);
    if(keys==null)return properties;
    ObjectNode result=null;
    for(String iri:keys){
      var value=properties.path(iri);
      if(!value.isTextual())continue;
      var normalized=LotValues.keyPart("IDENTITY",value);
      if(normalized!=null && !value.equals(normalized.get("value"))){
        if(result==null)result=properties.deepCopy();
        result.set(iri,normalized.get("value"));
      }
    }
    return result==null?properties:result;
  }

  private JsonNode cell(JsonNode row,String field,List<Integer> indices){
    return LotOccurrence.value(row,field,indices,csv);
  }
  private JsonNode raw(JsonNode row,String field,List<Integer> indices){
    var v=cell(row,field,indices);
    return v.isTextual()?JSON.getNodeFactory().textNode(ValueWhitespace.trim(v.asText())):v;
  }
  private List<JsonNode> parts(JsonNode row,JsonNode names,boolean optional,List<Integer> indices){
    var values=new ArrayList<JsonNode>();
    for(var field:names){
      var v=raw(row,field.asText(),indices);
      if(LotValues.missing(v))continue;
      String reader=str(fields.get(field.asText()),"reader");
      if(csv){
        var part=LotValues.keyPart(reader,v);
        check(part!=null);
        values.add(part);
        continue;
      }
      JsonNode typed=reader.startsWith("VALUE_MAP_")?v:LotValues.lotScalar(reader,v);
      check(typed!=null);
      values.add(JSON.valueToTree(List.of(reader,typed)));
    }
    check(values.size()==names.size() || optional && values.isEmpty());
    return List.copyOf(values);
  }
  private Key key(JsonNode projection,JsonNode hop,JsonNode row,List<Integer> indices){
    var values=parts(row,hop.get("key"),hop.path("optionalKey").asBoolean(),indices);
    if(values.isEmpty())return null;
    if(hop.has("recordGroup"))return groupKey(index(bundle.get("groups"),"id").get(str(hop,"recordGroup")),values);
    return new Key(str(projection,"typeCode"),str(projection,"classIri"),
        hop.path("identityScope").asText(str(projection,"node")),values);
  }
  /** Two rows of a file name the same object where these are equal. Empty when the row names none. */
  List<JsonNode> names(JsonNode key,JsonNode row){return parts(row,key,true,List.of());}
  private Key groupKey(JsonNode g,List<JsonNode> values){
    if(versioned)return new Key(terminal("record"),"","LOT",values);
    return new Key(terminal("record"),str(g,"classIri"),hash(List.of(g.get("id"),g.get("scope"))),values);
  }

  private JsonNode group(JsonNode record){return group(bundle.get("groups"),csv,record);}
  static JsonNode group(JsonNode bundle,JsonNode record){
    return group(bundle.get("groups"),"CSV".equals(bundle.path("source").path("mode").asText()),record);
  }
  static JsonNode group(JsonNode groups,boolean csv,JsonNode record){
    JsonNode matched=null,residual=null;
    for(var g:groups){
      if(g.get("when").isEmpty()){
        check(residual==null);
        residual=g;
        continue;
      }
      boolean fits=true;
      for(var condition:g.get("when")){
        var v=LotOccurrence.value(record,str(condition,"field"),List.of(),csv);
        if(!csv && v.isTextual())v=JSON.getNodeFactory().textNode(ValueWhitespace.trim(v.asText()));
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

  private final Map<Key,Set<UUID>> recordTargets=new HashMap<>();
  void prepareIdentities(List<Contribution> items){
    String root=terminal("record");
    for(var c:items){
      if(c.deleted() || c.excluded() || !root.equals(c.type()))continue;
      var g=group(c.record());
      if(g.get("key").isEmpty())continue;
      if(local!=null && technicalGroup(g))continue;
      var k=groupKey(g,parts(c.record(),g.get("key"),false,List.of()));
      recordTargets.computeIfAbsent(k,ignored->new HashSet<>()).add(c.urban());
    }
    canonicalize(items);
    prepared=true;
  }

  private boolean prepared;
  private final Map<Key,Contribution> canonical=new HashMap<>();
  private final Set<String> aliases=new HashSet<>();
  private final Set<UUID> sharedObjects=new HashSet<>();

  private void canonicalize(List<Contribution> items){
    // Choose the same source binding regardless of arrival order. Keep every row for validation.
    var ordered=new TreeMap<String,Integer>();
    for(int i=0;i<items.size();i++){
      var c=items.get(i);
      var p=projections.get(c.type());
      if(!c.deleted() && !c.excluded() && p!=null && "CANONICAL_KEY".equals(str(p,"resolutionStrategy")))
        check(ordered.put(c.binding(),i)==null);
    }
    for(int i:ordered.values())items.set(i,reconcile(items.get(i)));
  }

  // Only an explicitly scoped key, re-attested on this publication, can cross the lot boundary.
  private boolean isolate(JsonNode projection){
    return csv && "QUARANTINE_RELATION".equals(projection.path("onNoMatch").asText());
  }

  private Contribution reconcile(Contribution c){
    var p=projections.get(c.type());
    var step=nodes.get(str(p,"node")).get("path").get(p.get("step").intValue()-1);
    var k=key(p,step,c.record(),c.position().indices());
    if(step.has("recordGroup")){
      if((hasCodes || versioned || isolate(p)) && k!=null && !recordTargets.containsKey(k)){
        openAliases.add(c.handoff());
        return c;
      }
      return c.resolved(resolve(recordTargets,k));
    }
    if(k==null)return c;
    var prior=canonical.get(k);
    if(prior!=null){
      aliases.add(c.binding());
      sharedObjects.add(prior.urban());
      return c.resolved(prior.urban());
    }
    if(!step.has("identityScope")){
      canonical.put(k,c);
      return c;
    }
    String digest=digest(k);
    var saved=base.path("stableKeys").path(digest);
    UUID urban=c.urban();
    if(saved.isObject()){
      // Source occurrence IDs may change across snapshots. Only the explicit typed identity is stable.
      urban=UUID.fromString(str(saved,"urban"));
    }
    if(stableKeys.put(digest,Map.of("binding",c.binding(),"urban",urban.toString()))!=null)
      throw new Unresolved("MULTIPLE_MATCHES");
    var resolved=c.resolved(urban);
    canonical.put(k,resolved);
    return resolved;
  }

  private String terminal(String node){
    return projectionTypes.get(node+":"+(nodes.containsKey(node)?nodes.get(node).get("path").size():0));
  }
  private String localIdentity(JsonNode leaf,JsonNode row,List<Integer> indices){
    var spec=leaf.get("nativeList");
    boolean list="LIST".equals(str(spec,"kind"));
    var producer=list?leaf:fields.get(str(spec,"listField"));
    check(producer!=null && "LIST".equals(producer.at("/nativeList/kind").asText()));
    var id=producer.get("nativeList");
    var name=raw(row,str(producer,"field"),indices);
    if(LotValues.missing(name)){
      missingLists.add(str(leaf,"field"));
      return null;
    }
    check(name.isTextual());
    var namespace=id.has("scope")?List.of("SCOPE",str(id,"scope")):List.of("FIELD",str(producer,"field"));
    var listKey=List.of(namespace,name);
    var scope=List.of(event.get("lot"),bundle.at("/source/unitProfileRef"));
    String scheme=hash(List.of(scope,listKey));
    localLists.put(scheme,JSON.valueToTree(Map.of("kind","LIST","class","skos:ConceptScheme","identifier",name,
        "namespace",namespace)));
    if(list)return scheme;
    var code=raw(row,str(leaf,"field"),indices);
    check(code.isTextual() && !code.asText().isEmpty());
    String concept=hash(List.of(scope,List.of(listKey,code)));
    localLists.put(concept,JSON.valueToTree(Map.of("kind","CONCEPT","class","skos:Concept","scheme",scheme,
        "notation",code,"prefLabel",Map.of("it",code))));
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

  private void warning(String field,String code){
    warnings.merge(List.of(field,code),1L,Long::sum);
  }

  private static final class NativeReview {
    final Set<String> values=new TreeSet<>();
    String reason,lineage;
    long ordinal;

    void add(NativeReview other){
      values.addAll(other.values);
      if(reason==null || (other.reason.equals(reason)?other.ordinal<ordinal:"LIST_MISSING".equals(other.reason))){
        reason=other.reason;
        ordinal=other.ordinal;
        lineage=other.lineage;
      }
    }

    void add(String next,String value,Contribution c){
      values.add(value);
      long row=c.position().ordinal();
      // LotQuality keeps the first file occurrence of the highest priority reason.
      if(reason==null || (next.equals(reason)?row<ordinal:"LIST_MISSING".equals(next))){
        reason=next;
        ordinal=row;
        lineage=str(c.payload(),"lineageId");
      }
    }
  }

  private void observeNative(Contribution c,JsonNode leaf,String field,JsonNode comparison,boolean unresolved){
    // A grant notice belongs to the producer, including when several concepts depend on it.
    var producer=leaf.get("nativeList").path("listField").asText(field);
    var notice=csvReviews.get(producer);
    if(unresolved)warning(field,"UNRESOLVED_CODE");
    if(!unresolved && notice==null)return;
    String reason=unresolved?"LIST_MISSING":str(notice,"reason");
    check("LIST_MISSING".equals(reason) || "LIST_CHANGED".equals(reason));
    nativeReviews.computeIfAbsent(field,k->new NativeReview()).add(reason,comparison.asText(),c);
  }

  private void observedCsv(Contribution c,JsonNode leaf,JsonNode comparison,JsonNode value,boolean typeMatches){
    String field=str(leaf,"field"),lineage=str(c.payload(),"lineageId");
    boolean missing=LotValues.missing(comparison);
    if(missing && !leaf.has("constructor"))return;
    var column=csvColumns.path(field);
    if(column.has("enumHashes") && (missing || !column.get("enumHashes").has(hash(comparison))))warning(field,"ENUM");
    if(missing)return;
    if(!typeMatches)warning(field,"TYPE");
    if(value==null){
      add(unmatchedValues,field,hash(comparison));
      unmatchedRows.merge(field,1L,Long::sum);
    }
    if(leaf.has("nativeList")){
      if(typeMatches)observeNative(c,leaf,field,comparison,value==null);
      return;
    }
    if(value==null){
      if("VALUE_MAP_V2".equals(str(leaf,"reader"))){
        warning(field,"UNRESOLVED_CODE");
        reviewed(reviewLineages,field,lineage);
        residuals.computeIfAbsent(field,k->new TreeSet<>()).add(comparison.asText());
      }else if(typeMatches && !leaf.has("constructor"))warning(field,"FORMAT");
    }else if("VALUE_MAP_V2".equals(str(leaf,"reader"))){
      listValues.computeIfAbsent(field,k->new TreeSet<>()).add(comparison.asText());
      reviewed(listLineages,field,lineage);
    }
  }
  // Only the elements that a review names are looked for later.
  private void reviewed(Map<String,Set<String>> to,String field,String lineage){
    var found=to.computeIfAbsent(field,k->new HashSet<>());
    var review=csvReviews.get(field);
    if(review!=null && lineage.equals(review.path("lineageId").textValue()))found.add(lineage);
  }

  private void verifyCsvQuality(){
    var declared=new HashMap<List<String>,Long>();
    // report() enforces closed field names. Reconcile only the actual leaves of this graph.
    for(var a:event.path("anomalies"))if(fields.containsKey(str(a,"field")))
      check(declared.put(List.of(str(a,"field"),str(a,"code")),a.path("count").asLong())==null);
    for(var leaf:fields.values())if(CodelistValueVerifier.controlled(leaf)){
      String field=str(leaf,"field");
      var key=List.of(field,"UNRESOLVED_CODE");
      if(declared.containsKey(key))check(declared.remove(key).equals(unresolved.get(field)));
    }
    check(warnings.equals(declared));
    for(var r:csvReviews.values()){
      String field=str(r,"field"),reason=str(r,"reason");
      var leaf=fields.get(field);
      check(leaf!=null);
      if(leaf.has("nativeList")){
        var expected=nativeReviews.get(field);
        check(expected!=null && reason.equals(expected.reason) && expected.lineage.equals(str(r,"lineageId"))
            && hash(expected.values).equals(str(r,"distinctHash")));
        continue;
      }
      boolean unresolved=reviewLineages.containsKey(field);
      if(!unresolved)check(Set.of("LIST_MISSING","LIST_CHANGED").contains(reason));
      // Grant notices are external. Even a notice must cover the observed field,
      // the corresponding projection lineage and the exact sorted distinct set.
      var ids=unresolved?reviewLineages:listLineages;
      var values=unresolved?residuals:listValues;
      check(ids.getOrDefault(field,Set.of()).contains(str(r,"lineageId"))
          && hash(values.get(field)).equals(str(r,"distinctHash")));
    }
    check(csvReviews.keySet().containsAll(nativeReviews.keySet()) && csvReviews.keySet().containsAll(reviewLineages.keySet()));
  }

  private boolean technicalGroup(JsonNode group){
    for(var key:group.path("key"))if(CsvLocalKey.technical(fields.get(key.asText())))return true;
    return false;
  }

  // Reuse the exact promotion projection before reserving a delivery or returning its ACK.
  static void verifyProjection(JsonNode mapping,JsonNode lot,JsonNode payload,JsonNode raw,JsonNode columns){
    verifyProjection(mapping,lot,payload,raw,columns,Map.of());
  }

  static void verifyProjection(JsonNode mapping,JsonNode lot,JsonNode payload,JsonNode raw,JsonNode columns,
                               Map<String,CodelistValueVerifier> readers){
    var event=JSON.createObjectNode();
    event.set("lot",lot);
    var graph=new LotGraph(mapping,event,JSON.createObjectNode(),columns);
    graph.readers=readers;
    graph.properties(new Contribution(null,payload,raw),"pending");
  }

  private void properties(Contribution c,String id){properties(c,id,false);}

  // When measuring a quarantine the only source of values is the original.
  // No binding, property, pending decision or relationship can come from it.
  private void properties(Contribution c,String id,boolean held){
    var bindingKind=lot==null || held?null:lot.kind(c.binding());
    if(bindingKind==LotIndex.Kind.OPEN)openAliases.add(c.handoff());
    boolean open=held || openAlias(c) || c.excluded();
    var actual=c.payload().path("canonicalPayload");
    check(held || actual.isObject());
    var accepted=JSON.createObjectNode();
    var states=JSON.createObjectNode();
    var decimalLexemes=JSON.createObjectNode();
    var referenceOriginals=JSON.createObjectNode();
    var allowed=new HashSet<String>();
    for(var leaf:fields.values()){
      var target=leaf.get("target");
      if(!c.type().equals(terminal(str(target,"node"))))continue;
      String field=str(leaf,"field"),reader=str(leaf,"reader");
      if(CsvLocalKey.technical(leaf)){
        var original=raw(c.record(),field,List.of());
        if(!LotValues.missing(original)){
          observedCsv(c,leaf,original,original,true);
          representedValues.merge(field,1L,Long::sum);
        }
        continue;
      }
      String iri=str(target,"propertyIri");
      check(allowed.add(iri));
      var value=actual.get(iri);
      var indices=c.position().indices();
      var original=raw(c.record(),field,indices);
      if(CodelistValueVerifier.controlled(leaf))original=cell(c.record(),field,indices);
      boolean v2=CodelistV2.leaf(leaf);
      boolean missing=v2?CodelistPendingService.missing(original):LotValues.missing(original);
      if(!csv && !v2 && !missing && !leaf.has("constructor") && !leaf.has("transformations")
          && Set.of("IDENTITY","VALUE_MAP_V2").contains(reader))
        observe(field,hash(original));
      if(!held && value!=null)representedValues.merge(field,1L,Long::sum);
      if(!leaf.has("constructor") && missing)check(value==null);
      boolean typeMatches=!csv || missing || "string".equals(csvColumns.path(field).path("type").asText("string"));
      if(!held && csv && !CodelistValueVerifier.controlled(leaf))observedCsv(c,leaf,original,value,typeMatches);
      if(CodelistValueVerifier.controlled(leaf)){
        boolean third=CodelistV2.v3Leaf(leaf);
        JsonNode proof;
        if(held){
          if(missing && !v2)continue;
          var verifier=readers.get(field);
          if(v2)proof=verifier.resolveV2(CodelistPendingService.originals(leaf,c.record(),indices,csv));
          else{
            var result=verifier.resolve(CodelistPendingService.input(leaf,c.record(),indices,csv,c.payload()));
            proof=result.iri()==null?JSON.createObjectNode().put("status","UNRESOLVED").put("reason",result.reason())
                :JSON.createObjectNode().put("status","RESOLVED").put("iri",result.iri());
          }
          value=proof.get("iri");
        }else proof=CodelistPendingService.single(c.payload().path("codeResolutions").path(iri));
        if(third && proof.isMissingNode()){
          var originals=CodelistPendingService.originals(leaf,c.record(),indices,csv);
          check(CodelistV2.oversize(originals));
          proof=readers.get(field).resolveV2(originals);
        }
        if(missing && !third || v2 && CodelistV2.fieldMissing(proof)){
          check(value==null);
          if(v2)missingCells.merge(field,1L,Long::sum);
          if(third){
            var tuple=CodelistV2.originals(CodelistPendingService.originals(leaf,c.record(),indices,csv,proof));
            observeClass(field,hash(tuple),"missing");
          }else if(v2 && !missing && !field.equals(proof.path("failedField").textValue()))warning(field,"REQUIRED");
          continue;
        }
        Object key=v2?CodelistV2.originals(CodelistPendingService.originals(leaf,c.record(),indices,csv,proof)):original;
        String bucket=hash(key);
        if(v2){
          observe(field,bucket);
          if(value!=null)concept(field,Digest.of(bucket),Digest.of(hash(str(proof,"iri"))));
        }
        if(third){
          String kind=str(proof,"class");
          observeClass(field,bucket,kind.toLowerCase(Locale.ROOT));
          states.put(iri,"POSITIVE".equals(kind)?"resolved":"unresolved");
          if("DOUBT".equals(kind))pending(field,iri,key);
          if(value==null)continue;
          check("POSITIVE".equals(kind) && proof.path("iri").equals(value));
        }else{
          states.put(iri,str(proof,"status").toLowerCase(Locale.ROOT));
          if("unresolved".equalsIgnoreCase(str(proof,"status"))){
            check(value==null);
            unresolved.merge(field,1L,Long::sum);
            pendingOccurrences++;
            pendingCodes.add(Digest.of(hash(List.of(field,iri,key))));
            add(unmatchedValues,field,bucket);
            if(Set.of("AMBIGUOUS_CODE","NORMALIZATION_COLLISION","AMBIGUOUS").contains(str(proof,"reason"))){
              ambiguousRows.merge(field,1L,Long::sum);
              add(ambiguousCodes,field,bucket);
            }
          }else check(proof.path("iri").equals(value));
        }
      }else if(!typeMatches){
        check(value==null && !"VALUE_MAP_V1".equals(reader));
        if("VALUE_MAP_V2".equals(reader))unresolved.merge(field,1L,Long::sum);
      }else if(reader.startsWith("VALUE_MAP_")){
        if(!missing)check(original.isTextual());
        var mapping=maps.get(str(leaf,"valueMapRef"));
        check(mapping!=null);
        var entry=index(mapping.at("/definition/entries"),"code").get(original.asText());
        if(original.isMissingNode() || original.isNull() || original.asText().isEmpty())check(value==null);
        else if(entry==null){
          check("VALUE_MAP_V2".equals(reader) && value==null);
          unresolved.merge(field,1L,Long::sum);
          residuals.computeIfAbsent(field,k->new TreeSet<>()).add(original.asText());
        }else if(held)value=entry.get("concept");
        else check(entry.get("concept").equals(value));
      }else if(leaf.has("nativeList")){
        boolean noScheme=csv && "CONCEPT".equals(leaf.at("/nativeList/kind").asText())
            && LotValues.missing(raw(c.record(),str(leaf.get("nativeList"),"listField"),indices));
        if(held && !missing && !noScheme)value=original;
        check((missing || noScheme)==(value==null));
        if(!held && value!=null){
          check(value.isTextual() && value.equals(original));
          String key=localIdentity(leaf,c.record(),indices);
          if("LIST".equals(leaf.at("/nativeList/kind").asText()))continue;
          if(key==null){
            representedValues.merge(field,-1L,Long::sum);
            continue;
          }
          value=JSON.valueToTree(Map.of("localConcept",key));
        }
      }else{
        check(!"CONCEPT".equals(str(target,"role")));
        var input=cell(c.record(),field,indices);
        if(leaf.has("transformations") && !missing){
          check(original.isTextual());
          input=JSON.valueToTree(transform(original.asText(),leaf.get("transformations")));
        }
        JsonNode computed;
        if(leaf.has("constructor")){
          var result=LotValues.evaluate(leaf.get("constructor"),name->cell(c.record(),name,indices));
          computed=result.value();
          if(csv && result.formatError())warning(field,"FORMAT");
        }else computed=LotValues.lotScalar(reader,input);
        if(held)value=computed;
        else if(local!=null)CsvLocalKey.require(Objects.equals(value,computed),CsvLocalKey.MATERIALIZED);
        else check(Objects.equals(value,computed));
        if(value!=null && value.has("decimal") && input.isTextual() && !leaf.has("constructor"))
          decimalLexemes.set(iri,input);
      }
      if(held){
        if(csv && !CodelistValueVerifier.controlled(leaf))observedCsv(c,leaf,original,value,typeMatches);
        if(value!=null)representedValues.merge(field,1L,Long::sum);
        continue;
      }
      if("IDENTITY".equals(str(target,"role")))check(!LotValues.missing(value));
      if(value==null)continue;
      check(!value.isNull());
      // Validate and count the projection, without publishing any property of the absent endpoint.
      if(open)continue;
      if("Point".equals(value.path("type").asText()))geometries.put(hash(List.of(id,iri)),value);
      // Only the owner writes the triple. An alias is compared with that owner below.
      if(lot==null && !objects.containsKey(id))expected.add(hash(List.of(id,iri,value)));
      // Only a represented, single source cell. A constructor has no single original.
      var sourceCell=cell(c.record(),field,indices);
      if(sourceCell.isValueNode() && !sourceCell.isNull() && !sourceCell.equals(value) && !leaf.has("constructor")
          && !CodelistValueVerifier.controlled(leaf) && !leaf.has("nativeList"))
        referenceOriginals.set(iri,sourceCell);
      accepted.set(iri,value);
    }
    if(held)return;
    actual.fieldNames().forEachRemaining(k->{
      if(local!=null)CsvLocalKey.require(allowed.contains(k),CsvLocalKey.MATERIALIZED);
      else check(allowed.contains(k));
    });
    if(open){
      if(versioned)aliases.add(c.binding());
      return;
    }
    var classIri=lot==null?null:classIri(c);
    if(lot!=null){
      // The labels sent are compared, those of the earlier periods are only added to the object.
      var labels=c.payload().get("dataAccessLabels");
      if(bindingKind==LotIndex.Kind.GROUP){
        lot.reference(c.urban(),classIri,labels,comparable(c.type(),accepted));
        if(versioned)aliases.add(c.binding());
        return;
      }
      if(!states.isEmpty())conceptStates.put(id,states);
      if(lot.shared(c.urban()))lot.same(c.urban(),hash(List.of(comparable(c.type(),accepted),labels,states)));
      if(bindingKind==LotIndex.Kind.ALIAS){
        aliases.add(c.binding());
        return;
      }
      check(!objects.containsKey(id));
      lot.object();
      lot.content(c.urban(),classIri,labels,comparable(c.type(),accepted));
    }
    var existing=objects.get(id);
    if(existing!=null){
      if(existing.path("typeCode").asText().equals(c.type()) && aliases.contains(c.binding())){
        if(!comparable(c.type(),existing.get("properties")).equals(comparable(c.type(),accepted))
            || !sent.getOrDefault(id,existing.get("labels")).equals(c.payload().get("dataAccessLabels"))
            || !Objects.equals(existing.get("conceptStatus"),states.isEmpty()?null:states))
          throw new Unresolved("MULTIPLE_MATCHES");
        return;
      }
      // A reference to a group is an alias of its typed root, never a second object.
      var projection=projections.get(c.type());
      var hop=nodes.get(str(projection,"node")).get("path").get(c.position().step()-1);
      check(hop.has("recordGroup") && existing.get("classIri").equals(hop.get("classIri"))
          && sent.getOrDefault(id,existing.get("labels")).equals(c.payload().get("dataAccessLabels")));
      if(versioned)aliases.add(c.binding());
      var owner=comparable(str(existing,"typeCode"),existing.get("properties"));
      comparable(c.type(),accepted).fields().forEachRemaining(e->check(e.getValue().equals(owner.get(e.getKey()))));
      return;
    }
    if(lot==null)accepted.fields().forEachRemaining(e->check(triples.add(hash(List.of(id,e.getKey(),e.getValue())))));
    if(classIri==null)classIri=classIri(c);
    check(objects.put(id,JSON.valueToTree(Map.of("typeCode",c.type(),"classIri",classIri,
        "properties",accepted,"decimalLexemes",decimalLexemes,"handoffId",c.handoff(),"lineageId",c.payload().get("lineageId"),
        "labels",c.labels())))==null);
    if(!referenceOriginals.isEmpty())((ObjectNode)objects.get(id)).set("referenceOriginals",referenceOriginals);
    if(c.decision()!=null)sent.put(id,c.payload().get("dataAccessLabels"));
    if(!states.isEmpty())((ObjectNode)objects.get(id)).set("conceptStatus",states);
    types.computeIfAbsent(c.type(),ignored->new ArrayList<>()).add(id);
    counts.merge(c.type(),1L,Long::sum);
  }

  private final Map<String,JsonNode> sent=new HashMap<>();
  private JsonNode classIri(Contribution c){
    if(c.type().equals(terminal("record")))return group(c.record()).get("classIri");
    var p=projections.get(c.type());
    var hop=nodes.get(str(p,"node")).get("path").get(p.get("step").intValue()-1);
    return (hop.has("recordGroup")?hop:p).get("classIri");
  }

  // As LotCells.project in Ingestion: the cells of the node and of every node below it, in this occurrence.
  private boolean content(JsonNode row,String node,List<Integer> indices){
    for(var leaf:fields.values()){
      if(CsvLocalKey.technical(leaf))continue;
      String owner=str(leaf.get("target"),"node"),at=owner;
      while(!at.equals(node) && nodes.containsKey(at))at=str(nodes.get(at),"parent");
      if(!at.equals(node))continue;
      for(var position:LotOccurrence.positions(row,nodes.get(owner).path("portion").asText()))
        if(position.size()>=indices.size() && position.subList(0,indices.size()).equals(indices)
            && present(row,leaf,position))return true;
    }
    return false;
  }

  // A blank original is content only if its rule found something, as in Ingestion. A negative found nothing.
  private boolean present(JsonNode row,JsonNode leaf,List<Integer> position){
    String field=str(leaf,"field");
    if(CodelistV2.leaf(leaf) && !CodelistV2.v3Leaf(leaf))return !CodelistPendingService.missing(cell(row,field,position));
    if(!LotValues.missing(raw(row,field,position)))return true;
    return CodelistV2.v3Leaf(leaf) && !"NEGATIVE".equals(str(readers.get(field)
        .resolveV2(CodelistPendingService.originals(leaf,row,position,csv)),"class"));
  }

  private void link(Contribution parent,Contribution child,JsonNode p,JsonNode step,List<Integer> indices,
                    List<List<String>> requires,boolean content){
    if(parent==null)throw new Unresolved("NO_MATCH");
    // Below a missing record the object remains, without a link: the open reference above it says what is missing.
    if(openAlias(parent))return;
    var k=key(p,step,parent.record(),indices);
    UUID target=child==null?null:child.urban();
    if(k!=null){
      if((hasCodes || versioned || isolate(p)) && step.has("recordGroup") && !known(k)){
        check(child==null || openAlias(child));
        // The registry can also resolve this reference to a kept root, after both delivery paths meet.
        if(versioned)return;
        openLinks.addObject().put("origin",parent.urban().toString()).put("relation",str(step,"propertyIri"))
            .put("direction",str(step,"direction")).put("fingerprint",digest(k));
        return;
      }
      if(step.has("identityScope") && !step.has("recordGroup")){
        var matches=lot==null?available.getOrDefault(digest(k),List.of()):List.<External>of();
        if(matches.size()>1)throw new Unresolved("MULTIPLE_MATCHES");
        var match=lot!=null?lot.external(digest(k)):matches.isEmpty()?null:matches.getFirst();
        if(match!=null){
          if(lot==null?keys.containsKey(k):lot.known(digest(k)))throw new Unresolved("MULTIPLE_MATCHES");
          target=match.urban();
          dependencies.put(target.toString(),match.visible());
        }else target=resolve(k);
      }else target=resolve(k);
    }
    check(k!=null || content || !step.path("optionalKey").asBoolean());
    if(target==null)throw new Unresolved("NO_MATCH");
    check(child==null || target.equals(child.urban()));
    String a=parent.urban().toString(),b=target.toString(),iri=str(step,"propertyIri");
    boolean forward="FORWARD".equals(str(step,"direction"));
    String from=forward?a:b,to=forward?b:a;
    // Between two parts the foreign keys of the link prove both ends.
    check(!from.equals(to) && (lot!=null || objects.containsKey(a) && (objects.containsKey(b) || dependencies.containsKey(b))));
    var edge=List.of(from,iri,to);
    if(!requires.isEmpty()){
      suspendedEdges.add(Map.of("edge",edge,"requires",requires));
      return;
    }
    if(lot!=null){
      if(lot.edge(edge,lot.shared(parent.urban()) || lot.shared(target)))check(edges.add(edge));
      return;
    }
    expected.add(hash(edge));
    if(!edges.add(edge)){
      check(sharedObjects.contains(parent.urban()) || sharedObjects.contains(target));
      return;
    }
    check(inverse.add(List.of(to,iri,from)));
  }

  private boolean known(Key k){return lot==null?keys.containsKey(k):lot.known(digest(k));}
  private UUID resolve(Key k){return lot==null?resolve(keys,k):lot.target(digest(k));}

  // Two spellings with the same reading are the same key, as in the references between rows, in Semantic and in Ingestion.
  private List<String> csvKey(JsonNode row,JsonNode names){
    return parts(row,names,false,List.of()).stream().map(JsonNode::toString).toList();
  }

  // A complete composite key is minimal iff dropping any one component creates a duplicate.
  static boolean minimal(Set<List<String>> tuples){
    int width=tuples.iterator().next().size();
    if(width==1)return true;
    for(int i=0;i<width;i++){
      var seen=new HashSet<List<String>>();
      for(var tuple:tuples){
        var reduced=new ArrayList<>(tuple);
        reduced.remove(i);
        if(!seen.add(reduced))break;
      }
      if(seen.size()>=tuples.size())return false;
    }
    return true;
  }

  private void verifyDistribution(String field,JsonNode metric){
    var distribution=observations.getOrDefault(field,NOTHING);
    check(distribution.size()==metric.get("distribution").size());
    for(var bucket:metric.get("distribution"))
      check(distribution.number(Digest.of(str(bucket,"bucketHash")))==bucket.get("count").longValue());
  }

  // Resolve inputs in the proven occurrence, including suppressed properties.
  // Never attach another row's references to a recordGroup alias.
  private void bindInputs(Map<Slot,Contribution> row,Set<String> inputs){
    var refs=JSON.createObjectNode();
    for(var name:inputs){
      var target=fields.get(name).get("target");
      var source=row.get(new Slot(terminal(str(target,"node")),List.of()));
      if(source==null || openAlias(source))continue;
      var object=(ObjectNode)objects.get(source.urban().toString());
      String type=object==null?classIri(source).asText():str(object,"classIri");
      String revision=lot!=null?lot.revision.apply(source.urban()).toString():
          object.has("revisionId")?str(object,"revisionId"):UUID.randomUUID().toString();
      if(object!=null)object.put("revisionId",revision);
      refs.putObject(scopedInputs?name:str(target,"propertyIri")).put("objectId",source.urban().toString())
          .put("canonicalType",type).put("revisionId",revision);
    }
    for(var c:row.values()){
      var object=(ObjectNode)objects.get(c.urban().toString());
      if(object!=null && c.handoff().equals(str(object,"handoffId")))object.set("inputRefs",refs);
    }
  }

  ObjectNode build(List<Contribution> input){
    return build(input,Map.of());
  }

  ObjectNode build(List<Contribution> input,Map<String,CodelistValueVerifier> readers){
    this.readers=readers;
    if(CodelistV2.V3.equals(CodelistV2.profile(bundle))){
      var pins=new LotPins(bundle);
      for(var row:input)CodelistPendingService.verify(pins,row.payload(),row.record(),readers);
    }
    complete(input.size());
    var ordered=new ArrayList<>(input);
    if(!prepared && (hasCodes || csv))prepareIdentities(ordered);
    else if(!prepared)canonicalize(ordered);
    contributions(ordered);
    if(!hasCodes)csvKeys.values().forEach(tuples->check(minimal(tuples)));
    if(local!=null)local.verify(hasCodes);
    check(rows.size()+deletedRoots==event.get("represented").longValue());
    links();
    for(var edge:edges)check(triples.add(hash(edge)));
    check(triples.equals(expected) && new HashSet<>(bindings.values()).size()==objects.size());
    outcome();
    var proofs=obligations(objects.size(),aliases.size(),input.size(),()->List.of(event.get("outcomeHash"),triples,bindings));
    ObjectNode result=JSON.valueToTree(Map.of("objects",objects,"bindings",bindings,"typeIndex",types,"edges",edges,
        "inverse",inverse,"geometries",geometries,"aggregates",counts,"proofs",proofs,"nativeLists",localLists,"stableKeys",stableKeys));
    result.set("dependencies",JSON.valueToTree(dependencies));
    if(!suspendedEdges.isEmpty())result.set("suspendedEdges",JSON.valueToTree(suspendedEdges));
    if(!openLinks.isEmpty())result.set("openLinks",openLinks);
    result.get("objects").forEach(LotGraph::nativeValues);
    var geometryIndex=(ObjectNode)result.get("geometries");
    geometryIndex.fields().forEachRemaining(e->e.setValue(LotValues.nativeValue(e.getValue())));
    return result;
  }

  // H covers exact wire decimals. The native point uses decimal JSON numbers only after verification.
  private static void nativeValues(JsonNode object){
    ((ObjectNode)object.get("properties")).fields().forEachRemaining(e->e.setValue(LotValues.nativeValue(e.getValue())));
  }

  private void complete(long elements){
    check("COMPLETE".equals(str(event,"status")) && event.get("handoffCount").longValue()==elements);
    check("FULL_SNAPSHOT".equals(str(bundle,"changeRepresentationProfile")));
  }

  private final Set<String> seen=new HashSet<>(),lineages=new HashSet<>();
  private final Set<Long> ordinals=new HashSet<>();
  private final Map<String,Set<List<String>>> csvKeys=new HashMap<>();
  private long deleted,deletedRoots;
  private long heldElements,heldRows;

  private void observeRow(JsonNode record){
    for(String field:fields.keySet()){
      var cell=CodelistValueVerifier.controlled(fields.get(field))
          ?cell(record,field,List.of()):raw(record,field,List.of());
      if(!CodelistV2.leaf(fields.get(field)) && !LotValues.missing(cell))observe(field,hash(cell));
    }
  }

  /** The signed measures cover even rows rejected by UDP. Recompute them once per
   * original, independently of the number of failed projections or group boundaries. */
  void quarantine(long ordinal,JsonNode original,JsonNode items,String acquiredAt,Map<String,CodelistValueVerifier> readers){
    check(ordinal>=0 && ordinal<event.path("rows").asLong() && !items.isEmpty());
    this.readers=readers;
    heldRows++;
    heldElements+=items.size();
    var byType=new HashMap<String,String>();
    for(var item:items){
      String lineage=item.path("lineageId").textValue();
      if(lineage!=null){
        byType.put(item.path("typeCode").textValue(),lineage);
        if(!csv)lineages.add(lineage);
      }
    }
    if(!csv && !original.has("properties"))return;
    var record=csv?LotOccurrence.measuredCells(original):original.get("properties");
    if(csv)observeRow(record);
    for(var projection:projections.values()){
      String type=str(projection,"typeCode"),node=str(projection,"node");
      if(!type.equals(terminal(node)))continue;
      String portion=nodes.containsKey(node)?nodes.get(node).path("portion").asText():"";
      for(var indices:LotOccurrence.positions(record,portion)){
        var metadata=JSON.createObjectNode().put("acquiredAt",acquiredAt).put("lineageId",byType.getOrDefault(type,"absent"));
        metadata.putObject("sourceIdentity").put("typeCode",type).set("observedAt",original.path("changedAt"));
        metadata.putObject("lotOccurrence").put("ordinal",ordinal).put("group","held").put("node",node)
            .set("step",projection.get("step"));
        ((ObjectNode)metadata.get("lotOccurrence")).set("indices",JSON.valueToTree(indices));
        properties(new Contribution(null,metadata,record),null,true);
      }
    }
  }

  private void contributions(List<Contribution> ordered){
    String root=terminal("record");
    ordered.sort(Comparator.comparingInt(c->c.type().equals(root)?0:aliases.contains(c.binding())?2:1));
    for(var c:ordered){
      String lineage=str(c.payload(),"lineageId");
      // Only a winning contribution owns the binding. Still verify the position and projection of every input.
      String binding=c.excluded()?hash(List.of(c.binding(),c.handoff())):c.binding();
      check(seen.add(binding) && lineages.add(lineage) && (lot==null || csv || lot.element(binding,lineage)));
      var p=projections.get(c.type());
      var at=c.position();
      check(p!=null && at.node().equals(str(p,"node")) && at.step()==p.get("step").intValue()
          && at.ordinal()<event.path("rows").asLong());
      if(c.type().equals(root)){
        check(ordinals.add(at.ordinal()));
        if(csv)observeRow(c.record());
      }
      if(c.deleted() || c.excluded()){
        if(!c.deleted())properties(c,c.urban().toString());
        deleted++;
        if(c.type().equals(root))deletedRoots++;
        continue;
      }
      check(c.record().isObject());
      if(lot==null && !openAlias(c))check(bindings.put(c.binding(),c.urban())==null);
      var group=group(c.record());
      check(at.group().equals(str(group,"id")));
      properties(c,c.urban().toString());
      String row=at.row(event.get("lot"),bundle);
      var contributors=rows.computeIfAbsent(row,ignored->new HashMap<>());
      if(contributors.put(new Slot(c.type(),at.indices()),c)!=null)throw new Unresolved("MULTIPLE_MATCHES");
      if(root.equals(c.type()) && !group.get("key").isEmpty()){
        var names=group.get("key");
        if(local!=null && lot==null)local.add(bundle.get("scope"),group,csvKey(c.record(),names),c.urban());
        else if(local!=null)lot.unique(LotIndex.local(group),csvKey(c.record(),names));
        if(local!=null && technicalGroup(group))continue;
        var k=groupKey(group,parts(c.record(),names,false,List.of()));
        if(lot!=null)lot.unique(at.group(),csv?csvKey(c.record(),names):List.of(digest(k)));
        else if(csv){
          var tuples=csvKeys.computeIfAbsent(at.group(),ignored->new HashSet<>());
          if(!tuples.add(csvKey(c.record(),names)))throw new Unresolved("MULTIPLE_MATCHES");
          keys.computeIfAbsent(k,ignored->new HashSet<>()).add(c.urban());
        }else if(keys.putIfAbsent(k,Set.of(c.urban()))!=null)throw new Unresolved("MULTIPLE_MATCHES");
      }
      if(lot==null && "CANONICAL_KEY".equals(str(p,"resolutionStrategy"))){
        var step=nodes.get(str(p,"node")).get("path").get(p.get("step").intValue()-1);
        var k=key(p,step,c.record(),at.indices());
        if(k!=null && !step.has("recordGroup"))keys.computeIfAbsent(k,ignored->new HashSet<>()).add(c.urban());
      }
    }
  }

  private void links(){
    String root=terminal("record");
    var inputs=new HashSet<String>();
    if(CsvColumnAccess.enabled(bundle))for(var leaf:fields.values())
      for(var dep:leaf.path("dependsOn"))inputs.add(dep.textValue());
    for(var row:rows.values()){
      var record=row.get(new Slot(root,List.of()));
      if(record==null)throw new Unresolved("NO_MATCH");
      for(var c:row.values())check(record.record().equals(c.record())
          && record.payload().path("apiObservation").equals(c.payload().path("apiObservation")));
      var visited=new HashSet<Slot>();
      for(var p:projections.values()){
        String node=str(p,"node"),type=str(p,"typeCode");
        int step=p.get("step").intValue();
        if(step==0){
          var slot=new Slot(type,List.of());
          if(!row.containsKey(slot))throw new Unresolved("NO_MATCH");
          visited.add(slot);
          continue;
        }
        var n=nodes.get(node);
        String parentNode=str(n,"parent");
        String parent=step==1?terminal(parentNode):projectionTypes.get(node+":"+(step-1));
        var hop=n.get("path").get(step-1);
        for(var indices:LotOccurrence.positions(record.record(),n.path("portion").asText())){
          int prefix=step>1?indices.size():nodes.containsKey(parentNode)
              ?LotOccurrence.depth(nodes.get(parentNode).path("portion").asText()):0;
          var slot=new Slot(type,indices);
          var child=row.get(slot);
          if(child!=null)visited.add(slot);
          else if(step==n.get("path").size())unsent(record.record(),node,indices);
          boolean content=content(record.record(),node,indices);
          // Ingestion sends nothing for a node without a key when all the cells below it are empty.
          // Neither step of an optional path is there, so do not look for the parent of the second one.
          boolean group=hop.has("recordGroup"),optional=hop.path("optionalKey").asBoolean();
          if(child==null && (group || !content) && (hop.get("key").isEmpty()
              || (group || optional) && parts(record.record(),hop.get("key"),true,indices).isEmpty()))continue;
          var requires=new ArrayList<List<String>>();
          for(var keyField:hop.path("key")){
            var leaf=fields.get(keyField.asText());
            if(!CodelistValueVerifier.controlled(leaf))continue;
            String iri=str(leaf.get("target"),"propertyIri");
            var source=row.get(new Slot(terminal(str(leaf.get("target"),"node")),indices));
            if(source!=null && "unresolved".equals(states(source.urban().toString()).path(iri).asText()))requires.add(List.of(source.urban().toString(),iri));
          }
          try{
            link(row.get(new Slot(parent,indices.subList(0,prefix))),child,p,hop,indices,requires,content);
          }catch(Unresolved missingEndpoint){
            if(requires.isEmpty() || hasCodes && group)throw missingEndpoint;
            // Keep the remaining lot publishable, but never close a dependency
            // whose endpoint could not be uniquely pinned in this generation.
            suspendedEdges.add(Map.of("requires",requires));
          }
        }
      }
      check(visited.equals(row.keySet()));
      if(!inputs.isEmpty())bindInputs(row,inputs);
    }
  }

  private JsonNode states(String id){
    var object=objects.get(id);
    return object!=null?object.path("conceptStatus"):conceptStates.getOrDefault(id,JSON.missingNode());
  }

  // The counts declared by the producer against those observed on every element.
  private void outcome(){
    for(var field:missingLists){
      boolean reviewed=false;
      for(var r:event.get("reviews"))reviewed|=field.equals(str(r,"field")) && "LIST_MISSING".equals(str(r,"reason"));
      check(reviewed);
    }
    if(CodelistValueVerifier.present(bundle)){
      check(event.at("/pendingSummary/codes").asLong(-1)==pendingCodes.size()
          && event.at("/pendingSummary/occurrences").asLong(-1)==pendingOccurrences);
    }
    if(csv)verifyCsvQuality();
    else for(var r:event.get("reviews")){
      check(lineages.contains(str(r,"lineageId")) || lot!=null && lot.lineage(str(r,"lineageId")));
      var codes=residuals.get(str(r,"field"));
      if(codes!=null)check(hash(codes).equals(str(r,"distinctHash")));
    }
    for(var metric:event.get("measures")){
      String f=str(metric,"field");
      var leaf=fields.get(f);
      if(CodelistValueVerifier.controlled(leaf)){
        var tuples=observations.getOrDefault(f,NOTHING);
        if(CodelistV2.v3Leaf(leaf)){
          verifyClasses(f,metric);
          continue;
        }
        if(CodelistV2.leaf(leaf)){
          check(metric.path("missing").asLong(-1)==missingCells.getOrDefault(f,0L));
          check(metric.path("observations").asLong(-1)==sum(tuples)
              && metric.at("/coverage/matched").asLong(-1)==tuples.size()-unmatchedValues.getOrDefault(f,NOTHING).size());
        }
        if(metric.get("distribution").isEmpty() || CodelistV2.leaf(leaf))check(metric.path("distinct").asLong()==tuples.size());
        if(!metric.get("distribution").isEmpty())verifyDistribution(f,metric);
        check(metric.at("/coverage/ambiguous").asLong(-1)==ambiguousCodes.getOrDefault(f,NOTHING).size()
            && metric.at("/coverage/ambiguousRows").asLong(-1)==ambiguousRows.getOrDefault(f,0L)
            && metric.at("/coverage/unmatched").asLong(-1)==unmatchedValues.getOrDefault(f,NOTHING).size()
            && metric.at("/coverage/matchedRows").asLong(-1)==representedValues.getOrDefault(f,0L));
      }else if(csv){
        if(!metric.get("distribution").isEmpty() || leaf.has("codelist"))verifyDistribution(f,metric);
        else{
          // Not listed. Every row was proven against the approved file: its counts must be those of these rows.
          var values=observations.getOrDefault(f,NOTHING);
          check(metric.get("distinct").longValue()==values.size()
              && metric.get("observations").longValue()==sum(values));
        }
        if(!leaf.has("constructor") && !leaf.has("transformations") && "IDENTITY".equals(str(leaf,"reader")))
          check(representedValues.getOrDefault(f,0L)==metric.at("/coverage/matchedRows").asLong());
        check(metric.at("/coverage/unmatchedRows").asLong()==unmatchedRows.getOrDefault(f,0L)
            && metric.at("/coverage/unmatched").asLong()==unmatchedValues.getOrDefault(f,NOTHING).size());
        check(metric.at("/coverage/ambiguous").asLong()==0 && metric.at("/coverage/ambiguousRows").asLong()==0);
      }else if(!leaf.has("constructor") && !leaf.has("transformations") && deletedRoots==0){
        check(representedValues.getOrDefault(f,0L)==metric.at("/coverage/matchedRows").longValue());
        if(Set.of("IDENTITY","VALUE_MAP_V2").contains(str(leaf,"reader")))verifyDistribution(f,metric);
      }
      if("VALUE_MAP_V2".equals(str(fields.get(f),"reader")))
        check(unresolved.getOrDefault(f,0L)==metric.at("/coverage/unmatchedRows").longValue());
    }
  }

  private Map<String,String> obligations(long owned,long repeated,long elements,java.util.function.Supplier<List<?>> evidence){
    var proofs=new TreeMap<String,String>();
    for(var rule:bundle.get("obligations")){
      if(!"UDP".equals(str(rule,"owner")))continue;
      switch(str(rule,"code")){
        case "GRAPH_RECONCILIATION" -> check("GRAPH".equals(str(rule,"phase")));
        case "KEEP_OCCURRENCES" -> check(owned+repeated+deleted==elements);
        default -> throw new Unresolved("UNKNOWN_OBLIGATION");
      }
      proofs.put(hash(rule),hash(evidence.get()));
    }
    return proofs;
  }

  // --- A lot in parts -------------------------------------------------------------------------------------------

  /** True when an element can depend on another row: only then the first pass is needed. */
  static boolean crossing(JsonNode bundle){
    for(var node:bundle.path("nodes"))for(var hop:node.path("path"))if(!hop.get("key").isEmpty())return true;
    return false;
  }

  /** A link that waits for a controlled value of another row's object: its state is known only with the whole lot. */
  static boolean indivisible(JsonNode bundle){
    var fields=index(bundle.get("include"),"field");
    var nodes=index(bundle.get("nodes"),"id");
    for(var node:nodes.values())for(var hop:node.get("path"))for(var name:hop.get("key")){
      var leaf=fields.get(name.asText());
      if(!CodelistValueVerifier.controlled(leaf))continue;
      var owner=nodes.get(str(leaf.get("target"),"node"));
      if(owner!=null && owner.get("path").get(owner.get("path").size()-1).has("recordGroup"))return true;
    }
    return false;
  }

  /** First pass: what one element says about the identity of others. */
  void identify(Contribution c){
    if(c.deleted() || c.excluded())return;
    var p=projections.get(c.type());
    check(p!=null);
    if(c.type().equals(terminal("record"))){
      var g=group(c.record());
      if(!g.get("key").isEmpty() && !(local!=null && technicalGroup(g)))
        lot.root(digest(groupKey(g,parts(c.record(),g.get("key"),false,List.of()))),c.urban());
      for(var projection:projections.values())if(projection.get("step").intValue()>0)wanted(projection,c.record());
    }
    if(!"CANONICAL_KEY".equals(str(p,"resolutionStrategy")))return;
    var step=nodes.get(str(p,"node")).get("path").get(p.get("step").intValue()-1);
    var k=key(p,step,c.record(),c.position().indices());
    lot.canonical(c.binding(),c.urban(),k==null?null:digest(k),step.has("identityScope"),step.has("recordGroup"),isolate(p));
  }

  // The keys another partition may own, also when this lot sends no element for them.
  private void wanted(JsonNode projection,JsonNode record){
    var node=nodes.get(str(projection,"node"));
    var hop=node.get("path").get(projection.get("step").intValue()-1);
    if(!hop.has("identityScope") || hop.has("recordGroup"))return;
    for(var indices:LotOccurrence.positions(record,node.path("portion").asText())){
      try{
        var k=key(projection,hop,record,indices);
        if(k!=null)lot.wanted(digest(k));
      }catch(IllegalArgumentException incomplete){
        // The second pass decides whether this link must exist, with the same calculation.
      }
    }
  }

  /** Second pass over the elements of some rows, all of them for each row. Identities are already settled. */
  void part(List<Contribution> elements,Map<String,CodelistValueVerifier> readers){
    this.readers=readers;
    contributions(elements);
    links();
    objects.values().forEach(LotGraph::nativeValues);
  }

  Map<String,JsonNode> objects(){return objects;}
  Set<List<String>> edges(){return edges;}
  List<Object> suspendedEdges(){return suspendedEdges;}
  JsonNode openLinks(){return openLinks;}
  boolean hasOpenLinks(){return partHasOpenLinks || !openLinks.isEmpty();}
  Map<String,String> dependencies(){return dependencies;}
  Map<String,JsonNode> localLists(){return localLists;}
  Map<String,Long> counts(){return counts;}

  /** Adds the observations of a part. Its rows are not needed any more. */
  synchronized void absorb(LotGraph part){
    partHasOpenLinks|=part.hasOpenLinks();
    represented+=part.rows.size();
    repeated+=part.aliases.size();
    deleted+=part.deleted;
    deletedRoots+=part.deletedRoots;
    pendingOccurrences+=part.pendingOccurrences;
    missingLists.addAll(part.missingLists);
    part.pendingCodes.each((code,table,at)->pendingCodes.add(code));
    for(var pair:List.of(List.of(counts,part.counts),List.of(unresolved,part.unresolved),List.of(missingCells,part.missingCells),
        List.of(representedValues,part.representedValues),List.of(unmatchedRows,part.unmatchedRows),
        List.of(ambiguousRows,part.ambiguousRows)))add(pair.get(0),pair.get(1));
    add(warnings,part.warnings);
    part.observations.forEach((field,buckets)->{
      var known=observations.computeIfAbsent(field,k->new Digests(1));
      buckets.each((bucket,table,at)->known.count(bucket,table[at]));
    });
    part.frequencies.forEach((field,kinds)->add(frequencies.computeIfAbsent(field,k->new HashMap<>()),kinds));
    codes(ambiguousCodes,part.ambiguousCodes);
    codes(unmatchedValues,part.unmatchedValues);
    join(residuals,part.residuals);
    join(listValues,part.listValues);
    join(reviewLineages,part.reviewLineages);
    join(listLineages,part.listLineages);
    part.classes.forEach((field,buckets)->buckets.each((bucket,table,at)->observeClass(field,bucket,table[at])));
    part.conceptsByTuple.forEach((field,buckets)->
        buckets.each((bucket,table,at)->concept(field,bucket,new Digest(table[at],table[at+1]))));
    part.nativeReviews.forEach((field,review)->nativeReviews.computeIfAbsent(field,k->new NativeReview()).add(review));
  }
  private long represented,repeated;

  private static <K> void add(Map<K,Long> to,Map<K,Long> from){from.forEach((k,n)->to.merge(k,n,Long::sum));}
  private static void codes(Map<String,Digests> to,Map<String,Digests> from){
    from.forEach((field,codes)->{
      var known=to.computeIfAbsent(field,k->new Digests(0));
      codes.each((code,table,at)->known.add(code));
    });
  }
  private static final Digests NOTHING=new Digests(1);
  private static long sum(Digests counts){
    var sum=new long[1];
    counts.each((bucket,table,at)->sum[0]+=table[at]);
    return sum[0];
  }
  private static void join(Map<String,Set<String>> to,Map<String,Set<String>> from){
    // Sorted: the hash of the values is part of a review.
    from.forEach((field,values)->to.computeIfAbsent(field,k->new TreeSet<>()).addAll(values));
  }

  /** Proves the outcome on the sum of the parts. */
  Map<String,String> conclude(long elements,Map<String,CodelistValueVerifier> readers,List<?> evidence){
    this.readers=readers;
    complete(elements+heldElements);
    check(represented+deletedRoots+heldRows==event.get("represented").longValue());
    lot.conclude(local!=null && (elements!=0 || heldRows==0));
    outcome();
    return obligations(lot.objects(),repeated,elements,()->evidence);
  }
}
