package it.comune.trieste.ouf.udp;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.regex.Pattern;

/** Editorial evidence attached to a property contribution, independently of its value. */
final class RowPropertyProvenance {
  static final String KEY = "propertyProvenance";
  private static final Set<String> LABELS = Set.of("OPEN", "ANONYMOUS", "PERSONAL", "SENSITIVE", "RESTRICTED");
  private static final Pattern LITERAL_PERCENT = Pattern.compile("%(?![0-9A-Fa-f]{2})");
  private static final int MAX_DECODING_PASSES = 8;
  private static final Pattern DATE = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
  private static final Pattern CREDENTIAL_LABEL = Pattern.compile(
      "(?i)(?:^|[^\\p{Alnum}])(?:user(?:[_.-]?name)?|pass(?:wd|word)?|pwd|"
          + "(?:(?:access|refresh|id|auth|oauth|bearer|session|security|csrf|private|api)[_.-]?)?token|"
          + "api[_.-]?key|client[_.-]?secret|secret|credential(?:s)?|authorization(?:[_.-]?code)?|auth|oauth|"
          + "signature|sig|session(?:[_.-]?id)?|x[-_]amz[-_][a-z0-9_-]+|x[-_]goog[-_][a-z0-9_-]+)"
          + "(?:\\s*[:=]|/[^/]|$)");
  private static final Pattern CREDENTIAL_VALUE = Pattern.compile(
      "(?i)(?:\\b(?:basic|bearer)\\s+\\S|\\beyJ[A-Za-z0-9_-]+\\.[A-Za-z0-9_-]+\\.[A-Za-z0-9_-]+|"
          + "\\b(?:gh[pousr]_|github_pat_|sk_(?:live|test)_|sk-|xox[baprs]-)[A-Za-z0-9_-]+|"
          + "://[^/?#\\s]+@)");
  private static final Pattern OAUTH_CODE_PARAMETER = Pattern.compile("(?i)(?:^|[?&#;])code\\s*=");

  private RowPropertyProvenance() {}

  enum Kind {
    SOURCE_URL("sourceUrl"), CONSULTED_ON("consultedOn");
    final String field;
    Kind(String field) { this.field = field; }
  }

  record Field(String value, String sourceField) {}

  static Map<Kind,Field> read(Map<String,Object> handoff) {
    if (!handoff.containsKey(KEY)) return Map.of();
    if (!(handoff.get(KEY) instanceof Map<?,?> block) || !block.keySet().equals(Set.of("version", "row"))
        || !Integer.valueOf(1).equals(block.get("version"))
        || !(block.get("row") instanceof Map<?,?> row) || row.isEmpty()
        || !Set.of("sourceUrl", "consultedOn").containsAll(row.keySet())) throw invalid();
    var fields = new EnumMap<Kind,Field>(Kind.class);
    for (var kind : Kind.values()) {
      if (!row.containsKey(kind.field)) continue;
      if (!(row.get(kind.field) instanceof Map<?,?> field)
          || !field.keySet().equals(Set.of("value", "sourceField"))
          || !(field.get("sourceField") instanceof String sourceField) || !length(sourceField, 256)
          || !(field.get("value") instanceof String value)) throw invalid();
      if (!(kind == Kind.SOURCE_URL ? validUrl(value) : validDate(value))) throw invalid();
      fields.put(kind, new Field(value, sourceField));
    }
    return fields;
  }

  static Map<String,Object> verify(Map<String,Object> handoff, Map<String,Object> bundle) {
    var fields = read(handoff);
    if (fields.isEmpty()) return Map.of();
    boolean api = handoff.containsKey("apiObservation");
    if (api) requireApiConstraints(handoff);
    else publicationRef(handoff);
    List<?> mappings = mappings(bundle.get("provenanceMappings"), api);
    String labelKey = api ? "accessLabel" : "dataAccessLabel";
    Set<String> ruleKeys = Set.of("sourceField", "type", "target", labelKey);
    var source = HandoffIntakeService.object(handoff,"sourceIdentity");
    if (source == null) throw unverified();
    if (!(bundle.get("semanticMapping") instanceof Map<?,?> semantic)
        || !(semantic.get("sourceType") instanceof Map<?,?> sourceType)
        || !Objects.equals(source.get("sourceId"), sourceType.get("sourceId"))
        || !Objects.equals(source.get("typeCode"), sourceType.get("typeCode"))) throw unverified();

    var rules = new EnumMap<Kind,Map<?,?>>(Kind.class);
    for (Object item : mappings) {
      if (!(item instanceof Map<?,?> rule)
          || !rule.keySet().equals(ruleKeys)
          || !"ROW".equals(rule.get("target"))
          || !(rule.get("sourceField") instanceof String field) || !length(field, 256)
          || !(rule.get("type") instanceof String type)
          || !(rule.get(labelKey) instanceof String label) || !LABELS.contains(label)) throw unverified();
      Kind kind;
      try { kind = Kind.valueOf(type); }
      catch (IllegalArgumentException unknown) { throw unverified(); }
      if (rules.putIfAbsent(kind, rule) != null) throw unverified();
    }
    var verified = new LinkedHashMap<String,Object>();
    fields.forEach((kind, field) -> {
      var rule = rules.get(kind);
      if (rule == null || !field.sourceField().equals(rule.get("sourceField"))) throw unverified();
      verified.put(kind.field, Map.of("value", field.value(), "sourceField", field.sourceField(),
          "scope", "ROW", "dataAccessLabel", rule.get(labelKey)));
    });
    return Collections.unmodifiableMap(verified);
  }

  private static List<?> mappings(Object published, boolean api) {
    if (api) {
      if (!(published instanceof Map<?,?> versioned)
          || !versioned.keySet().equals(Set.of("version", "mappings"))
          || !Integer.valueOf(1).equals(versioned.get("version"))) throw unverified();
      published = versioned.get("mappings");
    }
    if (!(published instanceof List<?> mappings) || mappings.isEmpty()) throw unverified();
    return mappings;
  }

  static void validateApiHandoff(Map<String,Object> handoff) {
    if (!handoff.containsKey(KEY)) return;
    requireApiConstraints(handoff);
    read(handoff);
  }

  private static void requireApiConstraints(Map<String,Object> handoff) {
    if (!"UPSERT".equals(handoff.get("operation"))) throw invalid();
    if (handoff.containsKey("publicationRef")) publicationRef(handoff);
  }

  static String publicationRef(Map<String,Object> handoff) {
    if (!(handoff.get("publicationRef") instanceof String ref) || ref.isBlank()
        || !(handoff.get("contractRefs") instanceof Map<?,?> refs) || !ref.equals(refs.get("bundleRef")))
      throw unverified();
    return ref;
  }

  static Map<String,Object> visible(Object stored, UUID object, Map<String,String> scope,
      ServingAuthorizationContext auth) {
    if (!(stored instanceof Map<?,?> evidence)) return Map.of();
    var result = new LinkedHashMap<String,Object>();
    for (var kind : Kind.values()) {
      if (!(evidence.get(kind.field) instanceof Map<?,?> field) || !"ROW".equals(field.get("scope"))
          || !(field.get("sourceField") instanceof String sourceField)
          || !(field.get("value") instanceof String value)
          || !(field.get("dataAccessLabel") instanceof String label) || !LABELS.contains(label)
          || !auth.allowedDataLabels().contains(label)) continue;
      var context = new HashMap<>(scope);
      context.put("sourceField", sourceField);
      if (auth.permits("lineage.source.read", "object", object, label, context))
        result.put(kind.field, Map.of("value", value, "sourceField", sourceField, "scope", "ROW"));
    }
    return result;
  }

  static Map<String,Object> withoutEditorialEvidence(Map<String,Object> provenance) {
    if (!provenance.containsKey(KEY)) return provenance;
    var retained = new LinkedHashMap<>(provenance);
    retained.remove(KEY);
    return retained;
  }

  private static boolean length(String value, int limit) {
    return !value.isEmpty() && value.codePointCount(0, value.length()) <= limit;
  }

  private static boolean validDate(String value) {
    if (!DATE.matcher(value).matches()) return false;
    try {
      return LocalDate.parse(value).getYear() > 0;
    } catch (DateTimeParseException e) {
      return false;
    }
  }

  private static boolean validUrl(String value) {
    if (!length(value, 2048)) return false;
    try {
      URI uri = URI.create(value);
      if (!uri.isAbsolute() || !Set.of("http", "https").contains(uri.getScheme().toLowerCase(Locale.ROOT))
          || uri.getHost() == null || uri.getRawUserInfo() != null || uri.getPort() > 65535) return false;
      return credentialFree(uri.getHost()) && credentialFree(uri.getRawPath())
          && credentialFree(uri.getRawQuery()) && credentialFree(uri.getRawFragment());
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  private static boolean credentialFree(String component) {
    if (component == null) return true;
    // Rifiuta anche le codifiche eccessivamente annidate, prima di conservare l'URL.
    String decoded = component;
    for (int pass=0;pass<MAX_DECODING_PASSES;pass++) {
      if (decoded.codePoints().anyMatch(c -> Character.isISOControl(c) || c == '\uFFFD')
          || CREDENTIAL_LABEL.matcher(decoded).find() || CREDENTIAL_VALUE.matcher(decoded).find()
          || OAUTH_CODE_PARAMETER.matcher(decoded).find()) return false;
      // Un percento letterale decodificato può convivere con sequenze ancora codificate.
      String next = URLDecoder.decode(LITERAL_PERCENT.matcher(decoded).replaceAll("%25"), StandardCharsets.UTF_8);
      if (next.equals(decoded)) return true;
      decoded = next;
    }
    return false;
  }

  static Failure invalid() {
    return new Failure("UDP_PROPERTY_PROVENANCE_INVALID", "La provenienza della riga non è valida.");
  }

  static Failure unverified() {
    return new Failure("UDP_PROPERTY_PROVENANCE_UNVERIFIED", "La provenienza della riga non corrisponde al bundle approvato.");
  }

  static final class Failure extends IllegalArgumentException {
    private final String description;

    Failure(String code, String description) {
      super(code);
      this.description = description;
    }

    String description() {
      return description;
    }
  }
}
