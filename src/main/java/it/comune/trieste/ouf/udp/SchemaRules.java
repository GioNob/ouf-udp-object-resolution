package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.io.IOException;
import java.nio.file.Path;
import java.time.*;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import java.util.regex.Pattern;

/**
 * A packaged schema read once: each of its nodes becomes the short list of the checks that it really asks for, in the
 * order that decides which path is reported. A node is read when a value first reaches it, so recursive definitions
 * and large documents cost only what is used. The schema must not change afterwards.
 *
 * <p>The checks are small on purpose. A single recursive method that asked every node about every keyword left the JVM
 * with compiled code that it abandoned at every object: several times slower, and no gain from more processors.
 */
final class SchemaRules {
  /** Where a value is. The text is written only for a violation. */
  private record At(At up,String name,int index){
    static final At ROOT=new At(null,"$",0);
    At member(String name){return new At(this,name,0);}
    At item(int index){return new At(this,null,index);}
    String text(){
      if(up==null)return name;
      return up.text()+(name==null?"["+index+"]":"."+name);
    }
  }
  /** The place of the first violation, or null. */
  @FunctionalInterface private interface Check{At test(JsonNode value,At at);}
  /** A schema in another file, read from the package. */
  @FunctionalInterface interface Files{JsonNode schema(String resource) throws IOException;}

  // The patterns come only from the packaged schemas, never from data.
  private static final Map<String,Pattern> PATTERNS=new ConcurrentHashMap<>();

  private final JsonNode document;
  private final boolean fragment;
  private final Files files;
  private final Map<String,Rule> references=new ConcurrentHashMap<>();
  private final Rule root;

  /** @param document resolves the references of the schema, which otherwise are names of files beside base */
  SchemaRules(JsonNode schema,JsonNode document,boolean fragment,Path base,Files files){
    this.document=document;
    this.fragment=fragment;
    this.files=files;
    root=new Rule(schema,base);
  }

  void validate(JsonNode value){
    var wrong=root.test(value,At.ROOT);
    if(wrong!=null)throw new FrozenContractValidator.ContractViolation("UDP_CONTRACT_INVALID",List.of(wrong.text()));
  }

  // computeIfAbsent can lock even when the value is there: with many validations together they waited for each other.
  private static <K,T> T known(Map<K,T> values,K key,java.util.function.Function<K,T> read){
    var value=values.get(key);
    return value!=null?value:values.computeIfAbsent(key,read);
  }
  private static Pattern pattern(String text){return known(PATTERNS,text,Pattern::compile);}

  private final class Rule {
    private final JsonNode schema;
    private final Path base;
    private volatile Check[] checks;
    Rule(JsonNode schema,Path base){
      this.schema=schema;
      this.base=base;
    }

    At test(JsonNode value,At at){
      var checks=this.checks;
      if(checks==null)this.checks=checks=read();
      for(var check:checks){
        var wrong=check.test(value,at);
        if(wrong!=null)return wrong;
      }
      return null;
    }

    boolean accepts(JsonNode value,At at){
      try{return test(value,at)==null;}
      catch(FrozenContractValidator.ContractViolation unavailable){return false;}
    }

    private Rule rule(JsonNode schema){return new Rule(schema,base);}
    private List<Rule> rules(String keyword){
      var rules=new ArrayList<Rule>();
      for(var option:schema.get(keyword))rules.add(rule(option));
      return List.copyOf(rules);
    }

    private Check[] read(){
      var checks=new ArrayList<Check>();
      if(schema.has("$ref")){
        checks.add(document==null?file():definition());
        if(document==null || schema.size()==1)return checks.toArray(Check[]::new);
      }
      if(schema.has("oneOf")){
        var options=rules("oneOf");
        checks.add((value,at)->{
          int valid=0;
          for(var option:options)if(option.accepts(value,at))valid++;
          return valid==1?null:at;
        });
        if(document==null)return checks.toArray(Check[]::new);
      }
      if(schema.has("type"))checks.add(type(schema.get("type")));
      if(schema.has("not")){
        var not=rule(schema.get("not"));
        checks.add((value,at)->not.accepts(value,at)?at:null);
      }
      if(schema.has("maximum")){
        var maximum=schema.get("maximum");
        checks.add((value,at)->value.isNumber() && compare(value,maximum)>0?at:null);
      }
      if(schema.has("const")){
        var expected=schema.get("const");
        checks.add((value,at)->expected.equals(value)?null:at);
      }
      if(schema.has("enum"))checks.add(oneOfValues(schema.get("enum")));
      text(checks);
      if(schema.has("minimum")){
        var minimum=schema.get("minimum");
        checks.add((value,at)->value.isNumber() && compare(value,minimum)<0?at:null);
      }
      format(checks);
      if(schema.has("minProperties")){
        int least=schema.get("minProperties").intValue();
        checks.add((value,at)->value.isObject() && value.size()<least?at:null);
      }
      if(fragment && schema.has("maxProperties")){
        int most=schema.get("maxProperties").intValue();
        checks.add((value,at)->value.isObject() && value.size()>most?at:null);
      }
      for(var dependency:schema.path("dependentRequired").properties()){
        String name=dependency.getKey();
        var needed=texts(dependency.getValue());
        checks.add((value,at)->{
          if(value.has(name))for(String other:needed)if(!value.has(other))return at;
          return null;
        });
      }
      object(checks);
      array(checks);
      if(schema.has("allOf"))for(var part:rules("allOf"))checks.add(part::test);
      if(schema.has("if")){
        var condition=rule(schema.get("if"));
        var then=schema.has("then")?rule(schema.get("then")):null;
        var otherwise=fragment && schema.has("else")?rule(schema.get("else")):null;
        checks.add((value,at)->{
          var branch=condition.accepts(value,at)?then:otherwise;
          return branch==null?null:branch.test(value,at);
        });
      }
      if(schema.has("anyOf")){
        var options=rules("anyOf");
        checks.add((value,at)->{
          for(var option:options)if(option.accepts(value,at))return null;
          return at;
        });
      }
      return checks.toArray(Check[]::new);
    }

    /** Only the pinned document's own pointers. */
    private Check definition(){
      String pointer=schema.path("$ref").asText();
      if(!pointer.startsWith("#/$defs/"))return (value,at)->at;
      var definition=known(references,pointer,p->new Rule(document.at(JsonPointer.compile(p.substring(1))),base));
      return definition.schema.isMissingNode()?(value,at)->at:definition::test;
    }

    private Check file(){
      var file=base.resolve(schema.get("$ref").asText()).normalize();
      String resource="/"+file.toString().replace('\\','/');
      return (value,at)->{
        var rule=references.get(resource);
        if(rule==null)try{
          var read=files.schema(resource);
          rule=known(references,resource,r->new Rule(read,file.getParent()));
        }catch(IOException missing){
          throw new FrozenContractValidator.ContractViolation("UDP_CONTRACT_REF_UNAVAILABLE",List.of(at.text()));
        }
        return rule.test(value,at);
      };
    }

    private void text(List<Check> checks){
      boolean least=schema.has("minLength"),most=schema.has("maxLength");
      if(least || most){
        int from=least?schema.get("minLength").intValue():0,to=most?schema.get("maxLength").intValue():Integer.MAX_VALUE;
        checks.add((value,at)->{
          if(!value.isTextual())return null;
          String text=value.textValue();
          int length=text.codePointCount(0,text.length());
          return length<from || length>to?at:null;
        });
      }
      if(schema.has("pattern")){
        String pattern=schema.get("pattern").asText();
        checks.add((value,at)->value.isTextual() && !pattern(pattern).matcher(value.textValue()).find()?at:null);
      }
    }

    private void format(List<Check> checks){
      switch(schema.path("format").asText()){
        case "date-time" -> checks.add((value,at)->{
          if(value.isTextual())try{OffsetDateTime.parse(value.textValue());}catch(DateTimeParseException e){return at;}
          return null;
        });
        case "date" -> checks.add((value,at)->{
          if(value.isTextual())try{LocalDate.parse(value.textValue());}catch(DateTimeParseException e){return at;}
          return null;
        });
        default -> {}
      }
    }

    private void object(List<Check> checks){
      for(String name:texts(schema.path("required")))
        checks.add((value,at)->value.isObject() && !value.has(name)?at.member(name):null);
      var properties=schema.path("properties");
      for(var property:properties.properties()){
        String name=property.getKey();
        var rule=rule(property.getValue());
        checks.add((value,at)->{
          var member=value.isObject()?value.get(name):null;
          return member==null?null:rule.test(member,at.member(name));
        });
      }
      var extra=schema.path("additionalProperties");
      boolean closed=properties.isObject() && extra.isBoolean() && !extra.booleanValue();
      var names=document!=null && schema.has("propertyNames")?rule(schema.get("propertyNames")):null;
      var open=document!=null && extra.isObject()?rule(extra):null;
      if(!closed && names==null && open==null)return;
      var patterns=new LinkedHashMap<String,Rule>();
      if(document!=null)for(var pattern:schema.path("patternProperties").properties())
        patterns.put(pattern.getKey(),rule(pattern.getValue()));
      checks.add((value,at)->{
        if(value.isObject())for(var member:value.properties()){
          var wrong=member(member.getKey(),member.getValue(),at,properties,closed,names,patterns,open);
          if(wrong!=null)return wrong;
        }
        return null;
      });
    }

    private void array(List<Check> checks){
      if(schema.has("minItems")){
        int least=schema.get("minItems").intValue();
        checks.add((value,at)->value.isArray() && value.size()<least?at:null);
      }
      if(base.toString().isEmpty() && schema.has("maxItems")){
        int most=schema.get("maxItems").intValue();
        checks.add((value,at)->value.isArray() && value.size()>most?at:null);
      }
      if(schema.path("uniqueItems").asBoolean())checks.add((value,at)->{
        if(!value.isArray())return null;
        var seen=new HashSet<JsonNode>();
        for(var item:value)if(!seen.add(item))return at;
        return null;
      });
      if(document!=null && schema.has("contains")){
        var contained=rule(schema.get("contains"));
        checks.add((value,at)->{
          if(!value.isArray())return null;
          for(var item:value)if(contained.accepts(item,at))return null;
          return at;
        });
      }
      if(schema.has("items")){
        var rule=rule(schema.get("items"));
        checks.add((value,at)->{
          if(value.isArray())for(int i=0;i<value.size();i++){
            var wrong=rule.test(value.get(i),at.item(i));
            if(wrong!=null)return wrong;
          }
          return null;
        });
      }
    }
  }

  private static At member(String name,JsonNode value,At at,JsonNode properties,boolean closed,Rule names,
      Map<String,Rule> patterns,Rule open){
    if(names!=null){
      var wrong=names.test(JsonNodeFactory.instance.textNode(name),at);
      if(wrong!=null)return wrong;
    }
    boolean matched=properties.has(name);
    for(var pattern:patterns.entrySet())if(pattern(pattern.getKey()).matcher(name).find()){
      var wrong=pattern.getValue().test(value,at);
      if(wrong!=null)return wrong;
      matched=true;
    }
    if(matched)return null;
    if(closed)return at.member(name);
    return open==null?null:open.test(value,at.member(name));
  }

  private static List<String> texts(JsonNode items){
    var texts=new ArrayList<String>();
    for(var item:items)texts.add(item.asText());
    return List.copyOf(texts);
  }

  private static int compare(JsonNode value,JsonNode limit){
    return (value.isInt() || value.isLong()) && (limit.isInt() || limit.isLong())
        ?Long.compare(value.longValue(),limit.longValue()):value.decimalValue().compareTo(limit.decimalValue());
  }

  private static Check oneOfValues(JsonNode values){
    var texts=new HashSet<String>();
    for(var value:values)if(value.isTextual())texts.add(value.textValue());
    return (value,at)->{
      if(value.isTextual())return texts.contains(value.textValue())?null:at;
      for(var item:values)if(item.equals(value))return null;
      return at;
    };
  }

  private static Check type(JsonNode type){
    var names=type.isArray()?texts(type):List.of(type.asText());
    if(names.size()==1){
      String name=names.getFirst();
      return (value,at)->matches(name,value)?null:at;
    }
    return (value,at)->{
      for(String name:names)if(matches(name,value))return null;
      return at;
    };
  }

  private static boolean matches(String type,JsonNode value){
    return switch(type){
      case "object" -> value.isObject();
      case "array" -> value.isArray();
      case "string" -> value.isTextual();
      case "number" -> value.isNumber();
      case "integer" -> value.isIntegralNumber();
      case "boolean" -> value.isBoolean();
      case "null" -> value.isNull();
      default -> false;
    };
  }
}
