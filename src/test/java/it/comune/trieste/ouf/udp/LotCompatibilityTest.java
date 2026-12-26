package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotContractTest.vector;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class LotCompatibilityTest {
  private static LotContract contract;

  @BeforeAll static void setup() throws Exception {
    contract=new LotContract(new FrozenContractValidator(JSON));
  }

  private static ObjectNode preflight(){
    var candidate=vector("onboarding");
    ((ObjectNode)candidate.get("evidence")).remove("attestations");
    return candidate;
  }

  @Test void originalCandidateAndArchivedEvidenceHaveTheSameFingerprint(){
    var candidate=preflight();
    LotCompatibility.verifyCandidate(candidate,contract);
    var archived=vector("onboarding");
    var original=archived.deepCopy();
    assertThat(LotCompatibility.candidateHash(archived)).isEqualTo(hash(candidate));
    assertThat(archived).isEqualTo(original);
    assertThat(hash(archived)).isNotEqualTo(hash(candidate));
    ((ObjectNode)archived.at("/evidence/attestations/0")).put("attestationRef","another");
    assertThat(LotCompatibility.candidateHash(archived)).isEqualTo(hash(candidate));
    ((ObjectNode)archived.at("/evidence/thsApproval")).put("version",6);
    assertThat(LotCompatibility.candidateHash(archived)).isNotEqualTo(hash(candidate));
    assertThatThrownBy(()->LotCompatibility.verifyCandidate(original,contract)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test void archivedReceiptsAreValidatedSeparately(){
    var archived=vector("onboarding");
    var mapping=archived.get("mapping");
    var receipts=archived.at("/evidence/attestations");
    var now=OffsetDateTime.parse("2026-01-01T12:00:00Z");
    assertThatThrownBy(()->LotCompatibility.receipts(mapping,receipts,now)).isInstanceOf(IllegalArgumentException.class);
    for(var item:receipts)((ObjectNode)item).put("attestationRef","UDP".equals(str(item,"consumer"))
        ?java.util.UUID.randomUUID().toString():"ingestion:"+LotCompatibility.candidateHash(archived).substring(7));
    assertThat(LotCompatibility.receipts(mapping,receipts,now)).containsOnlyKeys("INGESTION_RUNTIME","UDP");
    var first=(ObjectNode)receipts.get(0);
    first.put("approved",true);
    assertThatThrownBy(()->LotCompatibility.receipts(mapping,receipts,now)).isInstanceOf(IllegalArgumentException.class);
    first.remove("compatible");
    assertThatThrownBy(()->LotCompatibility.receipts(mapping,receipts,now)).isInstanceOf(IllegalArgumentException.class);
    first.remove("approved");
    first.put("compatible",true).set("attestationRef",receipts.at("/1/attestationRef"));
    assertThatThrownBy(()->LotCompatibility.receipts(mapping,receipts,now)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test void referenceEnvelopeIsStructurallyValidButCannotInstall() throws Exception {
    var archived=LotGiro25Test.exchange("ths-api");
    ObjectNode candidate=archived.deepCopy();
    var receipts=((ObjectNode)candidate.get("evidence")).remove("attestations");
    assertThat(hash(candidate)).isEqualTo("sha256:7cd717aca936de7a3a444cbf9bad0e27c6c436e049aac600f361d304a20f7379");
    LotCompatibility.verifyCandidate(candidate,contract);
    var b=candidate.get("mapping");
    assertThatThrownBy(()->LotCompatibility.receipts(b,receipts,OffsetDateTime.parse("2026-01-01T22:00:00Z")))
        .isInstanceOf(IllegalArgumentException.class);
    var reduced=new PublishedRuntimeConfiguration.Profiles(LotIntake.map(candidate.get("publication")),null,null,null);
    assertThatThrownBy(()->LotCompatibility.nativePins(b,reduced)).isInstanceOf(IllegalArgumentException.class);
  }

  private static void denied(String path,Consumer<ObjectNode> change){
    var candidate=preflight();
    change.accept((ObjectNode)candidate.at(path));
    assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate,contract))
        .as("invalid candidate at %s",path).isInstanceOf(IllegalArgumentException.class);
  }

  @Test void unknownMissingAndAlternativeNamesAreRejected(){
    for(String path:List.of("","/evidence","/evidence/thsApproval","/evidence/nativeDecision"))
      denied(path,n->n.put("unknown",true));
    for(String key:List.of("thsProof","decisionRef","approved","historyAvailable","contractRefs","evidence"))
      denied("/evidence",n->n.put(key,true));
    denied("/evidence",n->n.set("thsProof",n.remove("thsApproval")));
    denied("/evidence/nativeDecision",n->n.set("decisionRef",n.remove("decisionId")));
    denied("/evidence/nativeDecision",n->{n.remove("decision");n.put("approved",true);});
    denied("/evidence/thsApproval",n->n.remove("version"));
    denied("/evidence/thsApproval",n->n.remove("configurationHash"));
    denied("/evidence",n->n.remove("manifest"));
    denied("/evidence",n->n.putNull("model"));
    denied("/publication",n->{var doc=n.deepCopy();n.removeAll();n.set("bundle",doc);});
  }

  @Test void approvalsAndPinsCannotBeSubstituted(){
    denied("/evidence/thsApproval",n->n.put("channel","other"));
    denied("/evidence/thsApproval",n->n.put("version","5"));
    denied("/evidence/thsApproval",n->n.put("receiptRef","synthetic:approval"));
    denied("/evidence",n->n.put("receiptRef","synthetic:approval"));
    denied("/evidence/nativeDecision",n->n.put("decision","REJECT"));
    denied("/evidence/nativeDecision",n->n.put("challengeId",""));
    denied("/evidence/nativeDecision",n->n.put("configRevision",9));
    denied("/evidence/model/result/approval",n->n.put("receiptRef","another"));
    denied("/evidence/manifest",n->n.put("turtle","drift"));
    denied("/evidence/model/plan",n->n.put("grain","drift"));
    for(String key:List.of("sourceSchemaRef","authorityPolicyRef","generation","changeRepresentationProfile",
        "onboardingVersionId","configurationHash","configRevision","bundleHash"))
      denied("/evidence",n->n.put(key,"drift"));
  }

  @Test void csvNativeUnitDigestIsIndependentOfTheFullProjection() throws Exception {
    ObjectNode source=LotGiro25Test.verifiedExample("esempi/liste.json").get("source").deepCopy();
    int rows=source.at("/observed/rowCount").asInt();
    ((ObjectNode)source.get("unitProfileRef")).put("schemaHash",hash("native selector"));
    LotOccurrence.verifyProfile(source,rows);
    assertThatThrownBy(()->LotOccurrence.verifyProfile(source,rows-1)).isInstanceOf(IllegalArgumentException.class);
    ((ObjectNode)source.get("observed")).put("rowCount",100_000);
    LotOccurrence.verifyProfile(source,100_000);
    assertThatThrownBy(()->LotOccurrence.verifyProfile(source,99_999)).isInstanceOf(IllegalArgumentException.class);
    ((ObjectNode)source.get("observed")).put("rowCount",LotOccurrence.MAX_ROWS+1);
    assertThatThrownBy(()->LotOccurrence.verifyProfile(source,Integer.MAX_VALUE)).isInstanceOf(IllegalArgumentException.class);
    ((ObjectNode)source.get("observed")).put("rowCount",rows);
    ((ObjectNode)source.get("projection")).put("delimiter","|");
    assertThatThrownBy(()->LotOccurrence.verifyProfile(source,rows)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test void csvApprovalUsesTheNativeDecisionWithoutAnApiVersion(){
    var b=vector("esempi/bundle-liste");
    var proof=JSON.createObjectNode();
    var decision=proof.putObject("nativeDecision").put("decision","APPROVE")
        .put("decisionId","b23ab287-d5d5-44bc-87bc-3556d48f941b").put("challengeId","312447e2-7b08-448f-ad58-f3a5bbd79110");
    for(String key:List.of("onboardingVersionId","configRevision","configurationHash"))decision.set(key,b.get(key));
    String receipt="ths:row-model:"+str(decision,"decisionId");
    ((ObjectNode)b.at("/model/approval")).put("receiptRef",receipt);
    proof.put("receiptRef",receipt);
    var ths=proof.putObject("thsApproval").put("channel","THS").put("receiptRef",receipt);
    ths.set("decisionId",decision.get("decisionId"));
    ths.set("configurationHash",b.get("configurationHash"));
    LotCompatibility.decisions(b,proof);
    ths.put("version",1);
    assertThatThrownBy(()->LotCompatibility.decisions(b,proof)).isInstanceOf(IllegalArgumentException.class);
    ths.remove("version");
    ths.put("configurationHash",hash("other"));
    assertThatThrownBy(()->LotCompatibility.decisions(b,proof)).isInstanceOf(IllegalArgumentException.class);
  }
}
