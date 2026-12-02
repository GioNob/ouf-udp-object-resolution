package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class OnboardingV4ProvenanceFixture {
  private OnboardingV4ProvenanceFixture() {}

  // PublishedBundleCompiler and RuntimePublicationEnvelope from Onboarding main (7293828).
  // The cap rule comes from SourceApiRuntimeTest.v4ProvenanceAccessLabelIsPartOfTheApprovedBundle.
  static Map<String,Object> bundle(ObjectMapper json) {
    try (var input=OnboardingV4ProvenanceFixture.class.getResourceAsStream("/onboarding-v4-approved-bundle.json")) {
      return json.readValue(input,new TypeReference<Map<String,Object>>(){});
    } catch (IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }

  static Publication publication(ObjectMapper json,int version) throws IOException {
    var bundle=bundle(json);
    if (version==3) {
      bundle.put("bundleVersion","3");
      bundle.put("createdFromOnboardingVersion","c1be9be0-725f-4f37-85a3-341b9357f003");
      bundle.put("effectiveFrom","2026-10-03T00:00:00.000000000Z");
      bundle.put("activatedAt","2026-10-03T00:00:00.000000000Z");
      bundle.put("checksum","sha256:bb4915d8726551ec7cb1e4b6063d15ad11b21c12905553e63f7179482b7c84d7");
    } else if (version!=1) {
      throw new IllegalArgumentException("Unknown fixture publication version "+version);
    }
    String versionId=(String)bundle.get("createdFromOnboardingVersion");
    String checksum=(String)bundle.get("checksum");
    String ref=bundle.get("bundleId")+":"+version+":"+checksum;
    var envelope=Map.of("publicationId","a1353680-a450-497e-8e02-cc000000000"+version,
        "tenantId","default","sourceId","s","onboardingVersionId",versionId,"publicationSequence",version,
        "sourceStatus","ACTIVE","checksum",checksum,"bundle",bundle);
    var runtime=HandoffIntakeService.object(HandoffIntakeService.object(bundle,"extractionProfile"),"runtime");
    var execution=HandoffIntakeService.object(runtime,"execution");
    var refs=new LinkedHashMap<String,Object>();
    refs.put("bundleRef",ref);
    for (String key : List.of("sourceSchemaRef","adapterProfileRef","semanticPublicationSetRef",
        "mappingRefs","authorityPolicyRef","relationshipResolutionStrategyRefs")) refs.put(key,execution.get(key));
    return new Publication(ref,Map.copyOf(refs),json.writeValueAsBytes(envelope));
  }

  record Publication(String ref,Map<String,Object> contractRefs,byte[] body) {}
}
