package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;
import static org.assertj.core.api.Assertions.assertThat;

class ServingOpenApiContractTest {
  @Test void publicationRefRequiresAnExactBundleReference() throws Exception {
    Object document;
    try (var input = Files.newInputStream(Path.of("docs/openapi-serving.yaml"))) {
      document = new Yaml().load(input);
    }
    var schema = new ObjectMapper().valueToTree(document)
        .at("/components/schemas/ObjectSearchQuery/properties/publicationRef");
    assertThat(schema.path("type").asText()).isEqualTo("string");
    assertThat(schema.path("maxLength").asInt()).isEqualTo(128);
    var pattern = Pattern.compile(schema.path("pattern").asText());

    String digest = "a".repeat(64);
    String validRef = "city:bundle_name:v1.2-prod:sha256:" + digest;
    String maxLengthRef = "b".repeat(54) + ":1:sha256:" + digest;
    assertThat(pattern.matcher(validRef).find()).isTrue();
    assertThat(maxLengthRef).hasSize(128);
    assertThat(pattern.matcher(maxLengthRef).find()).isTrue();

    for (String invalidRef : List.of("opaque-token", "bundle:1:sha256:" + "A".repeat(64),
        "bundle:1:sha256:" + "a".repeat(63), validRef + "\n", "." + validRef)) {
      assertThat(pattern.matcher(invalidRef).find()).as("publicationRef %s", invalidRef).isFalse();
    }
  }
}
