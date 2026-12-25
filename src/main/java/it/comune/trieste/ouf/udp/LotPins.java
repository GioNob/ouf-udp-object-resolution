package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/**
 * What an approved mapping says, read once for all the elements that are compared with it: each one only looks it up.
 * The mapping must not change afterwards. Every part is read when it is first asked for, so that a mapping without it is
 * refused where it was refused before.
 */
final class LotPins {
  final JsonNode bundle;
  /** The two kinds of source. */
  final boolean csv,schema;
  /** The mapping has a key valid only within its file, an access rule for each column, a value of a vocabulary. */
  final boolean local,columns,controlled;
  private volatile Map<String,JsonNode> projections,groups,fields,nodes,valueMaps;
  private volatile List<JsonNode> coded;
  private volatile Boolean repeated;

  LotPins(JsonNode bundle){
    this.bundle=bundle;
    String mode=bundle.path("source").path("mode").asText();
    csv="CSV".equals(mode);
    schema="SCHEMA".equals(mode);
    local=CsvLocalKey.present(bundle);
    columns=CsvColumnAccess.enabled(bundle);
    controlled=CodelistValueVerifier.present(bundle);
  }

  private Map<String,JsonNode> read(String list,String key){return Collections.unmodifiableMap(index(bundle.get(list),key));}
  Map<String,JsonNode> projections(){
    var known=projections;
    return known!=null?known:(projections=read("projections","typeCode"));
  }
  Map<String,JsonNode> groups(){
    var known=groups;
    return known!=null?known:(groups=read("groups","id"));
  }
  Map<String,JsonNode> fields(){
    var known=fields;
    return known!=null?known:(fields=read("include","field"));
  }
  Map<String,JsonNode> nodes(){
    var known=nodes;
    return known!=null?known:(nodes=read("nodes","id"));
  }
  Map<String,JsonNode> valueMaps(){
    var known=valueMaps;
    return known!=null?known:(valueMaps=read("valueMaps","valueMapRef"));
  }
  /** The columns with values of a vocabulary. */
  List<JsonNode> coded(){
    var known=coded;
    if(known!=null)return known;
    var found=new ArrayList<JsonNode>();
    for(var leaf:bundle.get("include"))if(CodelistValueVerifier.controlled(leaf))found.add(leaf);
    return coded=List.copyOf(found);
  }
  /** Two columns give the same property. */
  boolean repeated(){
    var known=repeated;
    return known!=null?known:(repeated=CsvColumnAccess.repeated(bundle));
  }
}
