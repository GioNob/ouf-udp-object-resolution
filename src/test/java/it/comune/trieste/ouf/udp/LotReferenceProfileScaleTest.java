package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotReferences.*;
import static it.comune.trieste.ouf.udp.LotReferencesTest.*;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.lang.management.ManagementFactory;
import java.util.*;
import org.junit.jupiter.api.Test;

class LotReferenceProfileScaleTest {
  @Test void streamFiveCitationsPerKeyWithContext(){
    var spec=LotReferencesIndexTest.spec();
    var rule=(ObjectNode)spec.get("rule");
    rule.remove("max_a");
    rule.withArray("colonne").add("c");
    var profile=rule.putObject("profilo");
    profile.putArray("modi").add("nome").add("identico");
    profile.putObject("categorie").putArray("Nastro").add("n.tro");
    ((ObjectNode)spec.at("/declaration/chiavi/K")).withArray("campi").add("c");
    var index=LotReferenceIndex.parse(spec);
    int size=100_000;
    var offers=new HashMap<List<String>,LotReferenceIndex.Posting>();
    var heap=ManagementFactory.getMemoryMXBean();
    long start=System.nanoTime(),peak=0;
    for(int i=0;i<size;i++){
      var row=JSON.createObjectNode().put("k","Nastro Isola "+(i/10)).put("c","C"+i%10);
      index.post("b",obj("b",i).id(),row,p->offers.put(p.key(),p));
      if(i%512==0)peak=Math.max(peak,heap.getHeapMemoryUsage().getUsed());
    }
    long built=System.nanoTime();
    assertThat(offers).hasSize(size);
    int found=0;
    for(int i=0;i<size;i++){
      var cell=new StringJoiner(";");
      for(int n=0;n<5;n++)cell.add("n.tro "+((i/10+n)%10_000)+" Ìsola");
      var row=JSON.createObjectNode().put("x",cell.toString()).put("c","C"+i%10);
      for(var token:index.plan().citations(row)){
        var offer=offers.get(token.key());
        var selection=new Selection(index.plan(),token,null,false);
        selection.accept(new Obj("b",offer.origin()),offer.text());
        var target=selection.result().target();
        if(target!=null && target.id().getLeastSignificantBits()==(i+10*(found%5))%size)found++;
      }
      if(i%512==0)peak=Math.max(peak,heap.getHeapMemoryUsage().getUsed());
    }
    long end=System.nanoTime();
    assertThat(found).isEqualTo(5*size);
    System.out.printf(Locale.ROOT,
        "reference-profile keys=%d matched=%d build_ms=%d resolve_ms=%d sampled_heap_bytes=%d max_heap_bytes=%d%n",
        size,found,(built-start)/1_000_000,(end-built)/1_000_000,peak,heap.getHeapMemoryUsage().getMax());
  }
}
