package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotContractTest.vector;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Frozen LotCells.read / LotHandoff.build / LotQuality.measure outputs from Ingestion.
 * Base plan "liste", with lista and voce as plain properties for the constructor cases.
 * Notices on lista only: LIST_CHANGED (changed, mixed), LIST_MISSING (missing).
 */
class LotCsvQualityTest {
  private final ObjectNode bundle=vector("esempi/bundle-liste");
  private final ObjectNode event=vector("esempi/esito");
  private final List<LotGraph.Contribution> items=new ArrayList<>();

  private void load(String name) throws Exception {
    try(var stream=getClass().getResourceAsStream("/csv-quality-ingestion.json")){
      var sample=decode(stream.readAllBytes()).required(name);
      if(sample.has("constructor")){
        for(int i:List.of(1,2)){
          var leaf=(ObjectNode)bundle.at("/include/"+i);
          leaf.remove("nativeList");
          ((ObjectNode)leaf.get("target")).put("role","PROPERTY");
        }
        ((ObjectNode)bundle.at("/include/2")).set("constructor",sample.get("constructor"));
      }
      for(var row:sample.get("rows")){
        String id=str(row,"lineageId");
        var p=JSON.createObjectNode().put("operation","UPSERT").put("lineageId",id).put("handoffId",id);
        p.putObject("sourceIdentity").put("sourceObjectId",id).set("typeCode",bundle.at("/scope/typeCode"));
        p.putObject("lotOccurrence").put("node","record").put("step",0).put("group","all")
            .put("ordinal",items.size()).putArray("indices");
        p.putArray("dataAccessLabels").addObject().put("labelId","OPEN");
        p.set("canonicalPayload",row.get("payload"));
        items.add(new LotGraph.Contribution(UUID.fromString(id),p,row.get("original")));
      }
      event.put("rows",items.size()).put("represented",items.size()).put("handoffCount",items.size()).putArray("results");
      for(String field:List.of("measures","anomalies","reviews"))event.set(field,sample.get(field));
    }
  }

  private void build(){
    event.put("outcomeHash",unsigned(event,"outcomeHash"));
    report(bundle,event);
    LotParts.build(items.reversed(),Map.of(),bundle,event);
  }

  @ParameterizedTest @ValueSource(strings={"point","join","mixed","changed","missing"})
  void matchesIngestionInReverseDeliveryOrder(String name) throws Exception {
    load(name);
    build();
  }

  // In a free column the list of hashes is as long as the file. The counts are compared with the rows received.
  @Test void freeColumnsCanOmitTheirBucketsButNotTheirCounts() throws Exception {
    load("point");
    for(var metric:event.get("measures"))((ObjectNode)metric).putArray("distribution");
    build();
    var metric=(ObjectNode)event.at("/measures/0");
    long distinct=metric.get("distinct").longValue();
    for(long wrong:List.of(0L,distinct-1,metric.get("observations").longValue()+1)){
      ((ObjectNode)metric.put("distinct",wrong).get("coverage")).put("matched",wrong);
      assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
    }
    ((ObjectNode)metric.put("distinct",distinct).get("coverage")).put("matched",distinct);
    build();
  }

  @Test void cannotOmitFormatsForMissingPrimaryCoordinates() throws Exception {
    load("point");
    ((ObjectNode)event.at("/anomalies/0")).put("count",3);
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
  }

  @Test void emptyJoinIsNotAFormatError() throws Exception {
    load("join");
    event.withArray("anomalies").addObject().put("field","voce").put("code","FORMAT").put("count",2).put("evidenceRef","trace");
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
  }

  @Test void completeConceptCannotContradictItsProducer() throws Exception {
    load("changed");
    ((ObjectNode)event.at("/reviews/1")).put("reason","LIST_MISSING");
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
  }

  @ParameterizedTest @ValueSource(ints={0,1})
  void noticeMustCoverProducerAndEveryObservedConcept(int omitted) throws Exception {
    load("changed");
    event.withArray("reviews").remove(omitted);
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
  }

  @Test void missingSchemeDoesNotEraseChangedValues() throws Exception {
    load("mixed");
    ((ObjectNode)event.at("/reviews/1")).put("distinctHash",hash(List.of("X")));
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
  }

  @Test void noticeAppliesToAllDependentFieldsRegardlessOfReviewOrder() throws Exception {
    load("changed");
    ObjectNode sibling=bundle.at("/include/2").deepCopy();
    sibling.put("field","second");
    ((ObjectNode)sibling.get("target")).put("propertyIri","urn:fixture:second");
    bundle.withArray("include").add(sibling);
    for(var item:items){
      var value=item.record().get("voce");
      ((ObjectNode)item.record()).set("second",value);
      ((ObjectNode)item.payload().get("canonicalPayload")).set("urn:fixture:second",value);
    }
    ObjectNode metric=event.at("/measures/2").deepCopy();
    event.withArray("measures").add(metric.put("field","second"));
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
    ObjectNode review=event.at("/reviews/1").deepCopy();
    event.withArray("reviews").insert(0,review.put("field","second"));
    build();
  }

  @ParameterizedTest @ValueSource(strings={"mixed","missing","changed"})
  void onlyFirstLineageOfHighestPriorityIsValid(String name) throws Exception {
    load(name);
    var review=(ObjectNode)event.at("/reviews/1");
    var other=items.stream().map(c->c.payload().get("lineageId")).filter(id->!id.equals(review.get("lineageId"))).findFirst();
    review.set("lineageId",other.orElseThrow());
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
  }
}
