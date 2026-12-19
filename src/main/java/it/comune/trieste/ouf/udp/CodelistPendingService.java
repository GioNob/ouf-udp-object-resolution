package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/** Input is built only from the verified lake occurrence, including pair/date dependencies. */
final class CodelistPendingService {
  static JsonNode single(JsonNode proof){
    if(!proof.isArray())return proof;
    check(proof.size()==1);
    return proof.get(0);
  }
  static ObjectNode input(JsonNode leaf,JsonNode raw,List<Integer> indices,boolean csv,JsonNode p){
    var input=JSON.createObjectNode();
    input.set("original",LotOccurrence.value(raw,str(leaf,"field"),indices,csv));
    input.set("observedAt",csv?p.path("acquiredAt"):p.at("/sourceIdentity/observedAt"));
    for(var dep:leaf.path("dependsOn")){
      String name=dep.asText();
      check(!input.has(name));
      var cell=LotOccurrence.value(raw,name,indices,csv);
      if(!cell.isMissingNode())input.set(name,cell);
    }
    return input;
  }

  static void verify(JsonNode b,JsonNode p,JsonNode raw,Map<String,CodelistValueVerifier> readers){
    if(!"UPSERT".equals(p.path("operation").asText())){check(!p.has("codeResolutions"));return;}
    boolean csv="CSV".equals(b.at("/source/mode").asText());
    var position=p.has("lotOccurrence")?LotOccurrence.parse(p):null;
    var indices=position==null?List.<Integer>of():position.indices();
    var proofs=p.path("codeResolutions");
    var expected=new HashSet<String>();
    for(var leaf:b.get("include")){
      if(!CodelistValueVerifier.controlled(leaf))continue;
      var rule=leaf.at("/codelist/rule");
      String node=str(rule,"node");
      if(position==null){check("record".equals(node));}
      else{
        if(!node.equals(position.node()))continue;
        int terminal=0;
        for(var n:b.get("nodes"))if(str(n,"id").equals(node))terminal=n.path("path").size();
        if(position.step()!=terminal)continue;
      }
      String iri=str(rule,"propertyIri");
      var canonical=p.path("canonicalPayload").get(iri);
      var context=input(leaf,raw,indices,csv,p);
      if(LotValues.missing(context.path("original"))){check(canonical==null);continue;}
      check(expected.add(iri) && proofs.has(iri));
      var reader=readers.get(str(leaf,"field"));
      check(reader!=null);
      reader.verify(context,single(proofs.get(iri)),canonical);
    }
    check(expected.size()==proofs.size());
  }
}
