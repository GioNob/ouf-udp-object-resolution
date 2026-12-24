package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.*;
import java.io.*;
import java.nio.file.*;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.stereotype.Component;

@Component
public final class FrozenContractValidator {
  // The patterns come only from the packaged schemas, never from data. A national list applies them to 35,000 entries.
  private static final Map<String,java.util.regex.Pattern> PATTERNS=new java.util.concurrent.ConcurrentHashMap<>();
  private static final Map<String,com.fasterxml.jackson.core.JsonPointer> POINTERS=new java.util.concurrent.ConcurrentHashMap<>();
  private static java.util.regex.Pattern pattern(String text){
    return PATTERNS.computeIfAbsent(text,java.util.regex.Pattern::compile);
  }

  // Packaged with the code: read once, not for each element of a lot. Nothing modifies the parsed schemas.
  private final Map<String,JsonNode> schemas=new java.util.concurrent.ConcurrentHashMap<>();
  private final ObjectMapper json;
  private final JsonNode document;
  private final boolean fragment;
  @org.springframework.beans.factory.annotation.Autowired
  public FrozenContractValidator(ObjectMapper json){this(json,null);}
  private FrozenContractValidator(ObjectMapper json,JsonNode document){
    this(json,document,false);
  }
  private FrozenContractValidator(ObjectMapper json,JsonNode document,boolean fragment){
    this.json=json;
    this.document=document;
    this.fragment=fragment;
  }
  // Resolve only the pinned document's own pointers, lazily for recursive definitions.
  void validateFragment(JsonNode doc,String name,JsonNode value){
    var schema=doc.path("$defs").get(name);
    if(schema==null)fail("$");
    new FrozenContractValidator(json,doc,true).validateLocal(schema,value);
  }
  void validateDocument(JsonNode doc,JsonNode value){
    new FrozenContractValidator(json,doc).validateLocal(doc,value);
  }
  public void validate(String resource,Object value){
    try{validateNode(schema(resource),json.valueToTree(value),"$",Path.of(resource.substring(1)).getParent());
    }catch(ContractViolation e){throw e.traced();
    }catch(IOException e){throw new ContractViolation("UDP_CONTRACT_SCHEMA_UNAVAILABLE",List.of("$"));}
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
  private void validateNode(JsonNode schema,JsonNode value,String path,Path base){
    if(document!=null && schema.has("$ref")){
      String pointer=schema.path("$ref").asText();
      if(!pointer.startsWith("#/$defs/"))fail(path);
      var definition=document.at(POINTERS.computeIfAbsent(pointer,p->com.fasterxml.jackson.core.JsonPointer.compile(p.substring(1))));
      if(definition.isMissingNode())fail(path);
      validateNode(definition,value,path,base);
      if(schema.size()==1)return;
    }
    else if(schema.has("$ref")){String raw=schema.get("$ref").asText();Path ref=base.resolve(raw).normalize();try{validateNode(schema("/"+ref.toString().replace('\\','/')),value,path,ref.getParent());return;}catch(IOException e){throw new ContractViolation("UDP_CONTRACT_REF_UNAVAILABLE",List.of(path));}}
    if(schema.has("oneOf")){int valid=0;for(JsonNode option:schema.get("oneOf"))if(isValid(option,value,path,base))valid++;if(valid!=1)fail(path);if(document==null)return;}
    if(schema.has("type")&&!matchesType(schema.get("type"),value))fail(path);
    if(schema.has("not")&&isValid(schema.get("not"),value,path,base))fail(path);
    if(value.isNumber()&&schema.has("maximum")&&value.decimalValue().compareTo(schema.get("maximum").decimalValue())>0)fail(path);
    if(schema.has("const")&&!schema.get("const").equals(value))fail(path);
    if(schema.has("enum")){boolean found=false;for(JsonNode item:schema.get("enum"))found|=item.equals(value);if(!found)fail(path);}
    if(value.isTextual()){
      String text=value.textValue();
      int length=text.codePointCount(0,text.length());
      if(schema.has("minLength")&&length<schema.get("minLength").intValue()
          ||schema.has("maxLength")&&length>schema.get("maxLength").intValue()
          ||schema.has("pattern")&&!pattern(schema.get("pattern").asText()).matcher(text).find())fail(path);
    }
    if(value.isNumber()&&schema.has("minimum")&&value.decimalValue().compareTo(schema.get("minimum").decimalValue())<0)fail(path);
    if(value.isTextual()&&"date-time".equals(schema.path("format").asText()))try{OffsetDateTime.parse(value.textValue());}catch(Exception e){fail(path);}
    if(value.isTextual()&&"date".equals(schema.path("format").asText()))try{java.time.LocalDate.parse(value.textValue());}catch(java.time.format.DateTimeParseException e){fail(path);}
    if(value.isObject()&&schema.has("minProperties")&&value.size()<schema.get("minProperties").intValue())fail(path);
    if(fragment && value.isObject() && schema.has("maxProperties") && value.size()>schema.get("maxProperties").intValue())fail(path);
    for(var dep:schema.path("dependentRequired").properties())if(value.has(dep.getKey()))
      for(var key:dep.getValue())if(!value.has(key.asText()))fail(path);
    if(value.isObject())validateObject(schema,value,path,base);if(value.isArray())validateArray(schema,value,path,base);
    if(schema.has("allOf"))for(JsonNode item:schema.get("allOf"))validateNode(item,value,path,base);
    if(schema.has("if")){
      String branch=isValid(schema.get("if"),value,path,base)?"then":"else";
      if(schema.has(branch) && (fragment || branch.equals("then")))validateNode(schema.get(branch),value,path,base);
    }
    if(schema.has("anyOf")){boolean valid=false;for(JsonNode option:schema.get("anyOf"))valid|=isValid(option,value,path,base);if(!valid)fail(path);}
  }
  void validateLocal(JsonNode expandedSchema,JsonNode value){
    try{validateNode(expandedSchema,value,"$",Path.of(""));}
    catch(ContractViolation e){throw e.traced();}
  }
  private void validateObject(JsonNode schema,JsonNode value,String path,Path base){
    var props=schema.path("properties");
    for(var r:schema.path("required"))if(!value.has(r.asText()))fail(path+"."+r.asText());
    for(var field:props.properties())if(value.has(field.getKey()))
      validateNode(field.getValue(),value.get(field.getKey()),path+"."+field.getKey(),base);
    var extra=schema.path("additionalProperties");
    boolean closed=props.isObject() && extra.isBoolean() && !extra.booleanValue();
    if(!closed && (document==null || !schema.has("propertyNames") && !extra.isObject()))return;
    for(var field:value.properties()){
      String name=field.getKey();
      if(document!=null && schema.has("propertyNames"))
        validateNode(schema.get("propertyNames"),json.getNodeFactory().textNode(name),path,base);
      boolean matched=props.has(name);
      if(document!=null)for(var pattern:schema.path("patternProperties").properties()){
        if(pattern(pattern.getKey()).matcher(name).find()){
          validateNode(pattern.getValue(),field.getValue(),path,base);
          matched=true;
        }
      }
      if(matched)continue;
      if(closed)fail(path+"."+name);
      if(document!=null && extra.isObject())validateNode(extra,field.getValue(),path+"."+name,base);
    }
  }
  private void validateArray(JsonNode schema,JsonNode value,String path,Path base){
    if(schema.has("minItems")&&value.size()<schema.get("minItems").intValue())fail(path);
    if(base.toString().isEmpty() && schema.has("maxItems") && value.size()>schema.get("maxItems").intValue())fail(path);
    if(schema.path("uniqueItems").asBoolean()){Set<JsonNode> seen=new HashSet<>();for(JsonNode item:value)if(!seen.add(item))fail(path);}
    if(document!=null && schema.has("contains")){
      boolean found=false;
      for(var item:value)if(isValid(schema.get("contains"),item,path,base)){found=true;break;}
      if(!found)fail(path);
    }
    if(schema.has("items"))for(int i=0;i<value.size();i++)validateNode(schema.get("items"),value.get(i),path+"["+i+"]",base);
  }
  private boolean isValid(JsonNode schema,JsonNode value,String path,Path base){try{validateNode(schema,value,path,base);return true;}catch(ContractViolation e){return false;}}
  private boolean matchesType(JsonNode type,JsonNode value){if(type.isArray()){for(JsonNode t:type)if(matches(t.asText(),value))return true;return false;}return matches(type.asText(),value);}
  private boolean matches(String t,JsonNode v){return switch(t){case "object"->v.isObject();case "array"->v.isArray();case "string"->v.isTextual();case "number"->v.isNumber();case "integer"->v.isIntegralNumber();case "boolean"->v.isBoolean();case "null"->v.isNull();default->false;};}
  // Most violations only answer no to one alternative of a schema. The trace, the costly part, belongs to those that leave.
  private static void fail(String path){throw new ContractViolation(List.of(path));}
  public static final class ContractViolation extends RuntimeException {
    private boolean silent;
    private ContractViolation(List<String> paths){super("UDP_CONTRACT_INVALID",null,false,false);safeCode="UDP_CONTRACT_INVALID";this.paths=List.copyOf(paths);silent=true;}
    private ContractViolation traced(){return silent?new ContractViolation(safeCode,paths):this;}
    private final String safeCode;private final List<String> paths;public ContractViolation(String safeCode,List<String> paths){super(safeCode);this.safeCode=safeCode;this.paths=List.copyOf(paths);}public String safeCode(){return safeCode;}public List<String> paths(){return paths;}}
}
