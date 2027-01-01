package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

record ApiObservation(String kind, String epoch, String rendering, String hash, String operation,
                      long revision, Long generation, OffsetDateTime observedAt, OffsetDateTime snapshotAt) {
  record State(long revision, String retiredBy, Long generation, OffsetDateTime absenceAt, UUID binding) {}
  enum Outcome {
    APPLIED, DUPLICATE, DUPLICATE_REPUBLISHED, CONFLICT, SUPERSEDED, RETIRED, REACTIVATED, SEEN, REVISION_ADVANCED
  }

  static ApiObservation parse(Map<String,Object> payload) {
    var obs = HandoffIntakeService.object(payload, "apiObservation");
    var source = HandoffIntakeService.object(payload, "sourceIdentity");
    var change = HandoffIntakeService.object(payload, "changeRepresentation");
    try {
      String id=(String)source.get("sourceObjectId");
      if (id.isEmpty() || id.codePointCount(0,id.length())>256
          || id.codePoints().anyMatch(cp->Character.isISOControl(cp) || cp>=0xD800 && cp<=0xDFFF))
        throw new IllegalArgumentException();
      String decimal=(String)source.get("sourceRevision");
      if (!decimal.matches("[1-9][0-9]{0,18}")) throw new IllegalArgumentException();
      long revision=Long.parseLong(decimal);
      Long generation = obs.get("generation") == null ? null : Long.valueOf(obs.get("generation").toString());
      Object sequence = change.get("eventSequence");
      if (!Objects.equals(Objects.toString(generation,null), Objects.toString(sequence,null)))
        throw new IllegalArgumentException();
      var snapshot = obs.get("snapshotAt") == null ? null : OffsetDateTime.parse((String)obs.get("snapshotAt"));
      var observed = OffsetDateTime.parse((String)source.get("observedAt"));
      if ("ABSENCE".equals(obs.get("kind")) && !observed.isEqual(snapshot)) throw new IllegalArgumentException();
      return new ApiObservation((String)obs.get("kind"), (String)obs.get("epoch"),
          (String)obs.get("renderedSchemaVersion"), ((String)obs.get("itemSha256")).replaceFirst("^sha256:",""),
          (String)payload.get("operation"), revision, generation, observed, snapshot);
    } catch (RuntimeException invalid) {
      throw new FrozenContractValidator.ContractViolation("UDP_CONTRACT_INVALID", List.of("$.apiObservation"));
    }
  }

  static String itemHash(ObjectNode item) {
    var normalized=item.deepCopy();
    if (item.has("revision")) normalized.put("revision",Long.toString(item.get("revision").longValue()));
    var canonical=new StringBuilder();
    appendCanonical(normalized,canonical);
    return HistoricalContractCatalog.hash(canonical.toString()).substring(7);
  }

  // The source item digest uses RFC 8785 and the decimal-string revision from the API contract.
  static void appendCanonical(JsonNode node,StringBuilder out) {
    if (node.isObject()) {
      var keys=new String[node.size()];
      int count=0;
      for (var names=node.fieldNames();names.hasNext();) keys[count++]=names.next();
      Arrays.sort(keys);
      out.append('{');
      boolean first=true;
      for (String key:keys) {
        if (!first) out.append(',');
        first=false;
        appendString(key,out);
        out.append(':');
        appendCanonical(node.get(key),out);
      }
      out.append('}');
    } else if (node.isArray()) {
      out.append('[');
      for (int i=0;i<node.size();i++) {
        if (i>0) out.append(',');
        appendCanonical(node.get(i),out);
      }
      out.append(']');
    } else if (node.isTextual()) {
      appendString(node.textValue(),out);
    } else if (node.isIntegralNumber() && node.canConvertToLong() && Math.abs(node.longValue())<=9007199254740991L
        && node.longValue()!=Long.MIN_VALUE) {
      out.append(node.longValue()); // Exact as a double: the general rule below gives the same digits.
    } else if (node.isNumber()) {
      double value=node.doubleValue();
      if (value==0) { out.append('0'); return; }
      if (value<0) out.append('-');
      double magnitude=Math.abs(value);
      var decimal=BigDecimal.valueOf(magnitude).stripTrailingZeros();
      if (decimal.precision()==2) {
        var shorter=new BigDecimal(magnitude).round(new MathContext(1,RoundingMode.HALF_EVEN));
        if (shorter.doubleValue()==magnitude) decimal=shorter.stripTrailingZeros();
      }
      int exponent=decimal.precision()-decimal.scale()-1;
      if (exponent>=-6 && exponent<21) out.append(decimal.toPlainString());
      else out.append(decimal.movePointLeft(exponent).stripTrailingZeros().toPlainString())
          .append('e').append(exponent>=0?"+":"").append(exponent);
    } else {
      out.append(node.asText());
    }
  }

  private static boolean plain(char c) {return c>=32 && c!='"' && c!='\\' && !Character.isSurrogate(c);}

  static void appendString(String value,StringBuilder out) {
    out.append('"');
    int ordinary=0;
    while (ordinary<value.length() && plain(value.charAt(ordinary))) ordinary++;
    out.append(value,0,ordinary);
    for (int i=ordinary;i<value.length();i++) {
      char c=value.charAt(i);
      switch (c) {
        case '"' -> out.append("\\\"");
        case '\\' -> out.append("\\\\");
        case '\b' -> out.append("\\b");
        case '\t' -> out.append("\\t");
        case '\n' -> out.append("\\n");
        case '\f' -> out.append("\\f");
        case '\r' -> out.append("\\r");
        default -> {
          if (c<32) out.append("\\u").append(HexFormat.of().toHexDigits(c));
          else if (Character.isHighSurrogate(c) && i+1<value.length() && Character.isLowSurrogate(value.charAt(i+1)))
            out.append(c).append(value.charAt(++i));
          else if (Character.isSurrogate(c)) throw new IllegalArgumentException();
          else out.append(c);
        }
      }
    }
    out.append('"');
  }

  Outcome decide(State state, boolean sameFingerprint, boolean conflict, boolean otherRendering) {
    if (conflict) return Outcome.CONFLICT;
    if (sameFingerprint) return Outcome.DUPLICATE;
    if (otherRendering) return Outcome.DUPLICATE_REPUBLISHED;
    boolean delete = operation.equals("TOMBSTONE");
    if (state == null) return delete ? Outcome.RETIRED : Outcome.APPLIED;
    boolean absent = "ABSENCE".equals(state.retiredBy);
    boolean active = state.retiredBy == null;
    if (kind.equals("ABSENCE")) {
      if (generation <= Objects.requireNonNullElse(state.generation, 0L) || revision != state.revision)
        return Outcome.SUPERSEDED;
      return active ? Outcome.RETIRED : Outcome.DUPLICATE;
    }
    if (revision < state.revision) return Outcome.SUPERSEDED;
    // Ingestion releases snapshot handoffs only after the complete generation has been validated.
    if (absent && kind.equals("PRESENCE")) {
      if (generation <= state.generation) return Outcome.SUPERSEDED;
      return state.binding == null ? Outcome.APPLIED : Outcome.REACTIVATED;
    }
    if (revision == state.revision) {
      if (active && kind.equals("PRESENCE")) return Outcome.SEEN;
      return Outcome.DUPLICATE;
    }
    if (delete) return active ? Outcome.RETIRED : Outcome.REVISION_ADVANCED;
    if (active) return Outcome.APPLIED;
    if (absent && (!kind.equals("EVENT") || !observedAt.isAfter(state.absenceAt))) return Outcome.SUPERSEDED;
    return state.binding == null ? Outcome.APPLIED : Outcome.REACTIVATED;
  }
}
