package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;

final class OnboardingV4ProvenanceFixture {
  private OnboardingV4ProvenanceFixture() {}

  // Wire fields pinned to Onboarding 7293828, SourceApiRuntimeTest
  // v4ProvenanceAccessLabelIsPartOfTheApprovedBundle, after THS confirmation and compilation.
  static Map<String,Object> publishedFields(ObjectMapper json) {
    try (var input=OnboardingV4ProvenanceFixture.class.getResourceAsStream("/onboarding-v4-approved-provenance.json")) {
      return json.readValue(input,new TypeReference<Map<String,Object>>(){});
    } catch (IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }
}
