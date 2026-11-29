package it.comune.trieste.ouf.udp;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Version 1 ROW evidence, bound to the checksum-verified publication used by this delivery. */
final class RowPropertyProvenance {
  static final String FIELD="propertyProvenance";
  private static final Map<String,String> TYPES=Map.of("sourceUrl","SOURCE_URL","consultedOn","CONSULTED_ON");
  private static final Pattern CREDENTIAL=Pattern.compile(
      "(?i)(?:^|[^a-z0-9])(?:[a-z0-9_-]*(?:token|secret|password|credential|signature)"
          +"|authorization|bearer|api[_-]?key|sig)(?:[=/:\\s]|$)"
          +"|eyJ[A-Za-z0-9_-]+\\.[A-Za-z0-9_-]+\\.[A-Za-z0-9_-]+");

  private RowPropertyProvenance() {}

  static void validateEnvelope(Map<String,Object> payload) {
    if(!payload.containsKey(FIELD))return;
    if(!payload.containsKey("apiObservation") || !"UPSERT".equals(payload.get("operation")))throw invalid();
    if(!(payload.get(FIELD) instanceof Map<?,?> extension) || !extension.keySet().equals(Set.of("version","row"))
        || !Integer.valueOf(1).equals(extension.get("version")) || !(extension.get("row") instanceof Map<?,?> row)
        || row.isEmpty() || !TYPES.keySet().containsAll(row.keySet()))throw invalid();
    for(var entry:row.entrySet()){
      if(!(entry.getValue() instanceof Map<?,?> evidence) || !evidence.keySet().equals(Set.of("value","sourceField"))
          || !(evidence.get("value") instanceof String value) || !field(evidence.get("sourceField")))
        throw invalid();
      if("sourceUrl".equals(entry.getKey()))validateUrl(value);
      else {
        if(!value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}"))throw invalid();
        try{LocalDate.parse(value);}catch(DateTimeParseException failure){throw invalid();}
      }
    }
  }

  static Map<String,Object> approved(Map<String,Object> payload,Map<String,Object> bundle) {
    if(!payload.containsKey(FIELD))return Map.of();
    validateEnvelope(payload);
    if(!(bundle.get("provenanceMappings") instanceof Map<?,?> published)
        || !Integer.valueOf(1).equals(published.get("version"))
        || !(published.get("mappings") instanceof List<?> mappings))throw unapproved();
    var rowMappings=new LinkedHashMap<String,Map<?,?>>();
    var targets=new java.util.HashSet<List<?>>();
    for(Object entry:mappings){
      if(!(entry instanceof Map<?,?> mapping) || !field(mapping.get("sourceField"))
          || !TYPES.containsValue(mapping.get("type")) || !(mapping.get("target") instanceof String target)
          || target.isBlank() || !targets.add(List.of(target,mapping.get("type"))))throw unapproved();
      if("ROW".equals(target))rowMappings.put((String)mapping.get("type"),mapping);
    }
    var row=(Map<?,?>)((Map<?,?>)payload.get(FIELD)).get("row");
    var result=new LinkedHashMap<String,Object>();
    for(var entry:row.entrySet()){
      var evidence=(Map<?,?>)entry.getValue();
      var mapping=rowMappings.get(TYPES.get(entry.getKey()));
      if(mapping==null || !evidence.get("sourceField").equals(mapping.get("sourceField")))throw unapproved();
      var approved=new LinkedHashMap<String,Object>();
      approved.put("value",evidence.get("value"));
      approved.put("sourceField",evidence.get("sourceField"));
      approved.put("scope","ROW");
      // A published mapping can pin the field before it ships its access label. Keep the
      // evidence bound to the contribution and omit it from lineage until that label is proven.
      if(mapping.get("accessLabel") instanceof String label && !label.isBlank())approved.put("accessLabel",label);
      result.put((String)entry.getKey(),Map.copyOf(approved));
    }
    return Map.of("version",1,"row",Map.copyOf(result));
  }

  static Map<String,Object> visible(Object extension,ServingAuthorizationContext auth,Object id,Map<String,String> scope) {
    if(!(extension instanceof Map<?,?> block) || !(block.get("row") instanceof Map<?,?> row))return Map.of();
    var visible=new LinkedHashMap<String,Object>();
    for(String key:TYPES.keySet()){
      if(!(row.get(key) instanceof Map<?,?> field) || !(field.get("accessLabel") instanceof String label)
          || !(field.get("sourceField") instanceof String sourceField))continue;
      var attributes=new LinkedHashMap<>(scope);
      attributes.put("sourceField",sourceField);
      if(auth.permits("lineage.source.read","object",id,label,attributes))
        visible.put(key,Map.of("value",field.get("value"),"sourceField",sourceField,"scope","ROW"));
    }
    return visible.isEmpty()?Map.of():Map.of("version",1,"row",visible);
  }

  static Map<String,Object> withoutEvidence(Map<String,Object> provenance) {
    if(!provenance.containsKey(FIELD))return provenance;
    var safe=new LinkedHashMap<>(provenance);
    safe.remove(FIELD);
    return safe;
  }

  private static boolean field(Object value) {
    return value instanceof String name && !name.isBlank() && name.length()<=256
        && name.chars().noneMatch(Character::isISOControl);
  }

  private static void validateUrl(String value) {
    if(value.length()>2048)throw invalid();
    try{
      URI uri=URI.create(value);
      if(uri.getHost()==null || uri.getRawUserInfo()!=null || uri.getScheme()==null
          || !Set.of("http","https").contains(uri.getScheme().toLowerCase(Locale.ROOT)))throw invalid();
      String decoded=value;
      for(int depth=0;depth<4;depth++){
        if(decoded.chars().anyMatch(Character::isISOControl) || CREDENTIAL.matcher(decoded).find())throw invalid();
        if(!decoded.contains("%"))return;
        decoded=URLDecoder.decode(decoded,StandardCharsets.UTF_8);
      }
      throw invalid();
    }catch(IllegalArgumentException failure){throw invalid();}
  }

  private static FrozenContractValidator.ContractViolation invalid() {
    return new FrozenContractValidator.ContractViolation("UDP_PROPERTY_PROVENANCE_INVALID",List.of("$.propertyProvenance"));
  }

  private static IllegalStateException unapproved() {
    return new IllegalStateException("UDP_PROPERTY_PROVENANCE_UNAPPROVED");
  }
}
