package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.*;
import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;

@Component
public final class FrozenContractValidator {
  private static final Path HERE=Path.of("");
  // Packaged with the code: read once, not for each element of a lot. Nothing modifies the parsed schemas.
  private final Map<String,JsonNode> schemas=new ConcurrentHashMap<>();
  private final Map<String,SchemaRules> resources=new ConcurrentHashMap<>();
  private final ObjectMapper json;
  public FrozenContractValidator(ObjectMapper json){this.json=json;}

  /** For a schema that validates many messages: whoever keeps the schema keeps its rules. */
  SchemaRules local(JsonNode schema){return new SchemaRules(schema,null,false,HERE,this::schema);}
  /** Resolves only the pinned document's own pointers. */
  SchemaRules document(JsonNode doc){return new SchemaRules(doc,doc,false,HERE,this::schema);}

  /** One definition of a document, for whoever keeps the document. */
  SchemaRules fragment(JsonNode doc,String name){
    var schema=doc.path("$defs").get(name);
    if(schema==null)throw new ContractViolation("UDP_CONTRACT_INVALID",List.of("$"));
    return new SchemaRules(schema,doc,true,HERE,this::schema);
  }
  void validateFragment(JsonNode doc,String name,JsonNode value){fragment(doc,name).validate(value);}
  void validateDocument(JsonNode doc,JsonNode value){document(doc).validate(value);}
  void validateLocal(JsonNode expandedSchema,JsonNode value){local(expandedSchema).validate(value);}
  public void validate(String resource,Object value){
    var rules=resources.get(resource);
    if(rules==null)try{
      rules=new SchemaRules(schema(resource),null,false,Path.of(resource.substring(1)).getParent(),this::schema);
      resources.put(resource,rules);
    }catch(IOException e){throw new ContractViolation("UDP_CONTRACT_SCHEMA_UNAVAILABLE",List.of("$"));}
    rules.validate(tree(value));
  }
  // The conversion gives back an equal tree when there is no decimal number: then the copy is only a cost.
  private JsonNode tree(Object value){return value instanceof JsonNode node && plain(node)?node:json.valueToTree(value);}
  private static boolean plain(JsonNode node){
    if(!node.isContainerNode())return node.isTextual() || node.isInt() || node.isLong() || node.isBoolean() || node.isNull();
    for(var child:node)if(!plain(child))return false;
    return true;
  }
  private JsonNode schema(String resource) throws IOException {
    var known=schemas.get(resource);
    if(known!=null)return known;
    try(InputStream in=getClass().getResourceAsStream(resource)){
      if(in==null)throw new IOException("missing");
      var schema=json.readTree(in);
      schemas.put(resource,schema);
      return schema;
    }
  }
  public static final class ContractViolation extends RuntimeException {
    private final String safeCode;private final List<String> paths;public ContractViolation(String safeCode,List<String> paths){super(safeCode);this.safeCode=safeCode;this.paths=List.copyOf(paths);}public String safeCode(){return safeCode;}public List<String> paths(){return paths;}}
}
