package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/**
 * Evaluates a lot as a whole, then divided into parts of one row, of two and of all, as LotBuild does. The content must be
 * the same, and what one refuses the other refuses. The result, or the refusal, is the one of the whole.
 */
final class LotParts {
  private LotParts(){}

  static ObjectNode build(List<LotGraph.Contribution> items,Map<String,CodelistValueVerifier> readers,JsonNode bundle,JsonNode event){
    return build(items,readers,bundle,event,JSON.createObjectNode(),JSON.createObjectNode());
  }

  static ObjectNode build(List<LotGraph.Contribution> items,Map<String,CodelistValueVerifier> readers,JsonNode bundle,JsonNode event,
                          JsonNode base,JsonNode columns){
    RuntimeException refused=null;
    ObjectNode whole=null;
    try{whole=new LotGraph(bundle,event,base,columns).build(items,readers);}
    catch(RuntimeException failure){refused=failure;}
    for(int rows:List.of(1,2,Integer.MAX_VALUE)){
      if(rows<Integer.MAX_VALUE && LotGraph.indivisible(bundle))continue;
      try{
        var parts=divided(items,readers,bundle,event,base,columns,rows);
        if(refused!=null)throw new AssertionError("Accepted in parts of "+rows+" rows",refused);
        assertThat(parts).as("parts of "+rows+" rows").isEqualTo(content(whole));
      }catch(RuntimeException failure){
        if(refused==null)throw failure;
        assertThat(failure.toString()).as("parts of "+rows+" rows").isEqualTo(refused.toString());
      }
    }
    if(refused!=null)throw refused;
    return whole;
  }

  private static Map<String,Object> divided(List<LotGraph.Contribution> items,Map<String,CodelistValueVerifier> readers,JsonNode bundle,
                                            JsonNode event,JsonNode base,JsonNode columns,int size){
    if(CodelistV2.V3.equals(CodelistV2.profile(bundle)))
      for(var c:items)CodelistPendingService.verify(bundle,c.payload(),c.record(),readers);
    var parts=new ArrayList<List<LotGraph.Contribution>>();
    var rows=new TreeMap<Long,List<LotGraph.Contribution>>(Comparator.reverseOrder());
    for(var c:items)rows.computeIfAbsent(c.position().ordinal(),k->new ArrayList<>()).add(c);
    int n=0;
    for(var row:rows.values()){
      if(n++%size==0)parts.add(new ArrayList<>());
      parts.getLast().addAll(row);
    }
    var index=new LotIndex(id->UUID.nameUUIDFromBytes(id.toString().getBytes()),
        "CSV".equals(bundle.at("/source/mode").asText()) && LotOccurrence.hasCodes(event));
    if(LotGraph.crossing(bundle))for(var part:parts){
      var graph=new LotGraph(bundle,event,JSON.createObjectNode(),columns,index);
      part.forEach(graph::identify);
    }
    var before=new HashMap<Digests.Digest,UUID>();
    base.path("stableKeys").properties().forEach(e->before.put(Digests.Digest.of(e.getKey()),UUID.fromString(str(e.getValue(),"urban"))));
    index.settle(before::get);
    var whole=new LotGraph(bundle,event,JSON.createObjectNode(),columns,index);
    var objects=new TreeMap<String,JsonNode>();
    var edges=new TreeSet<String>();
    var suspended=new TreeSet<String>();
    var lists=new TreeMap<String,JsonNode>();
    var dependencies=new TreeMap<String,String>();
    for(var part:parts){
      var graph=new LotGraph(bundle,event,JSON.createObjectNode(),columns,index);
      graph.part(new ArrayList<>(part.stream().map(c->new LotGraph.Contribution(index.urban(c.binding(),c.urban()),c.payload(),c.record()))
          .toList()),readers);
      // Both are primary keys in the database.
      objects.putAll(graph.objects());
      graph.edges().forEach(e->edges.add(e.toString()));
      graph.suspendedEdges().forEach(e->suspended.add(named(JSON.valueToTree(e))));
      graph.openLinks().forEach(e->suspended.add(named(e)));
      lists.putAll(graph.localLists());
      dependencies.putAll(graph.dependencies());
      whole.absorb(graph);
    }
    whole.conclude(items.size(),readers,List.of("evidence"));
    var stable=new TreeMap<String,Object>();
    index.stable((key,binding,urban)->assertThat(stable.put(key,Map.of("binding",binding,"urban",urban.toString()))).isNull());
    // As LotBuild.complete does on what was written.
    check(index.objects()==objects.size() && index.edges()==edges.size() && index.stable()==stable.size());
    return content(objects,edges,suspended,lists,dependencies,stable,whole.counts());
  }

  private static Map<String,Object> content(JsonNode document){
    var objects=new TreeMap<String,JsonNode>();
    document.get("objects").properties().forEach(e->objects.put(e.getKey(),e.getValue()));
    var edges=new TreeSet<String>();
    document.get("edges").forEach(e->edges.add(List.of(e.get(0).asText(),e.get(1).asText(),e.get(2).asText()).toString()));
    var suspended=new TreeSet<String>();
    document.path("suspendedEdges").forEach(e->suspended.add(named(e)));
    document.path("openLinks").forEach(e->suspended.add(named(e)));
    return content(objects,edges,suspended,document.get("nativeLists"),document.get("dependencies"),document.get("stableKeys"),
        document.get("aggregates"));
  }

  private static Map<String,Object> content(Map<String,JsonNode> objects,Set<String> edges,Set<String> suspended,Object lists,
                                            Object dependencies,Object stable,Object counts){
    var result=new LinkedHashMap<String,Object>();
    objects.forEach((id,object)->{
      ObjectNode copy=object.deepCopy();
      // A random identifier in the whole, derived from the object in the parts.
      copy.remove("revisionId");
      copy.path("inputRefs").forEach(ref->((ObjectNode)ref).put("revisionId","of "+str(ref,"objectId")));
      result.put(id,named(copy));
    });
    result.put("edges",edges);
    result.put("suspended",suspended);
    result.put("lists",named(JSON.valueToTree(lists)));
    result.put("dependencies",named(JSON.valueToTree(dependencies)));
    result.put("keys",named(JSON.valueToTree(stable)));
    result.put("counts",named(JSON.valueToTree(counts)));
    return result;
  }
  private static String named(JsonNode value){
    try{return JSON.writer().with(com.fasterxml.jackson.databind.SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
        .writeValueAsString(JSON.treeToValue(value,Object.class));}
    catch(com.fasterxml.jackson.core.JsonProcessingException failure){throw new AssertionError(failure);}
  }
}
