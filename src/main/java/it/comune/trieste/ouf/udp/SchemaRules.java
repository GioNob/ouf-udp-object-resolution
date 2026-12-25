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
 *
 * <p>Nearly all the values are valid. So a value is first only accepted, without an order and without keeping its place;
 * when it is not, the ordered checks tell which violation is the first.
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
  @FunctionalInterface private interface Check{
    At test(JsonNode value,At at);
    /** The same answer, without a place. Whoever asks other rules has a way of its own. */
    default boolean passes(JsonNode value){return test(value,At.ROOT)==null;}
  }
  private record Both(Check ordered,java.util.function.Predicate<JsonNode> quick) implements Check {
    @Override public At test(JsonNode value,At at){return ordered.test(value,at);}
    @Override public boolean passes(JsonNode value){return quick.test(value);}
  }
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
    if(root.accepts(value))return;
    var wrong=root.test(value,At.ROOT);
    if(wrong!=null)throw new FrozenContractValidator.ContractViolation("UDP_CONTRACT_INVALID",List.of(wrong.text()));
  }

  // computeIfAbsent can lock even when the value is there: with many validations together they waited for each other.
  private static <K,T> T known(Map<K,T> values,K key,java.util.function.Function<K,T> read){
    var value=values.get(key);
    return value!=null?value:values.computeIfAbsent(key,read);
  }
  private static Pattern pattern(String text){return known(PATTERNS,text,SchemaRules::compile);}

  // The JSON Pointer grammar of the contracts, whose bytes are frozen by shared digests. Java repeats a group by recursion
  // and a path of a few thousand characters exhausts the stack. Each character has one reading only, so the possessive
  // form accepts exactly the same texts without going back.
  private static final String POINTER="^(?:/(?:[^~/]|~[01])*)*$",POSSESSIVE="^(?:/(?:[^~/]|~[01])*+)*+$";
  private static Pattern compile(String text){return Pattern.compile(POINTER.equals(text)?POSSESSIVE:text);}

  private final class Rule {
    private final JsonNode schema;
    private final Path base;
    private volatile Check[] checks;
    Rule(JsonNode schema,Path base){
      this.schema=schema;
      this.base=base;
    }

    At test(JsonNode value,At at){
      for(var check:checks()){
        var wrong=check.test(value,at);
        if(wrong!=null)return wrong;
      }
      return null;
    }
    private Check[] checks(){
      var checks=this.checks;
      if(checks==null)this.checks=checks=read();
      return checks;
    }

    boolean passes(JsonNode value){
      for(var check:checks())if(!check.passes(value))return false;
      return true;
    }
    boolean accepts(JsonNode value){
      try{return passes(value);}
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
          for(var option:options)if(option.accepts(value))valid++;
          return valid==1?null:at;
        });
        if(document==null)return checks.toArray(Check[]::new);
      }
      if(schema.has("type"))checks.add(type(schema.get("type")));
      if(schema.has("not")){
        var not=rule(schema.get("not"));
        checks.add((value,at)->not.accepts(value)?at:null);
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
      if(schema.has("allOf"))for(var part:rules("allOf"))checks.add(new Both(part::test,part::passes));
      if(schema.has("if")){
        var condition=rule(schema.get("if"));
        var then=schema.has("then")?rule(schema.get("then")):null;
        var otherwise=fragment && schema.has("else")?rule(schema.get("else")):null;
        checks.add(new Both((value,at)->{
          var branch=condition.accepts(value)?then:otherwise;
          return branch==null?null:branch.test(value,at);
        },value->{
          var branch=condition.accepts(value)?then:otherwise;
          return branch==null || branch.passes(value);
        }));
      }
      if(schema.has("anyOf")){
        var options=rules("anyOf");
        checks.add((value,at)->{
          for(var option:options)if(option.accepts(value))return null;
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
      return definition.schema.isMissingNode()?(value,at)->at:new Both(definition::test,definition::passes);
    }

    private Check file(){
      var file=base.resolve(schema.get("$ref").asText()).normalize();
      String resource="/"+file.toString().replace('\\','/');
      return new Both((value,at)->file(resource,file.getParent(),at).test(value,at),
          value->file(resource,file.getParent(),At.ROOT).passes(value));
    }
    private Rule file(String resource,Path base,At at){
      var rule=references.get(resource);
      if(rule==null)try{
        var read=files.schema(resource);
        rule=known(references,resource,r->new Rule(read,base));
      }catch(IOException missing){
        throw new FrozenContractValidator.ContractViolation("UDP_CONTRACT_REF_UNAVAILABLE",List.of(at.text()));
      }
      return rule;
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
        var plain=PlainPattern.of(pattern);
        checks.add((value,at)->value.isTextual() && !(plain!=null && plain.surely(value.textValue()))
            && !pattern(pattern).matcher(value.textValue()).find()?at:null);
      }
    }

    private void format(List<Check> checks){
      switch(schema.path("format").asText()){
        case "date-time" -> checks.add((value,at)->{
          if(value.isTextual() && !ordinary(value.textValue()))try{OffsetDateTime.parse(value.textValue());}catch(DateTimeParseException e){return at;}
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
      var required=new LinkedHashSet<>(texts(schema.path("required")));
      var properties=schema.path("properties");
      var members=new ArrayList<Member>();
      for(var property:properties.properties())
        members.add(new Member(property.getKey(),required.remove(property.getKey()),rule(property.getValue())));
      var extra=schema.path("additionalProperties");
      boolean closed=properties.isObject() && extra.isBoolean() && !extra.booleanValue();
      var names=document!=null && schema.has("propertyNames")?rule(schema.get("propertyNames")):null;
      var open=document!=null && extra.isObject()?rule(extra):null;
      var patterns=new LinkedHashMap<String,Rule>();
      if(document!=null && (closed || names!=null || open!=null))for(var pattern:schema.path("patternProperties").properties())
        patterns.put(pattern.getKey(),rule(pattern.getValue()));
      boolean only=closed && names==null && patterns.isEmpty();
      if(only || !members.isEmpty() || !required.isEmpty())
        checks.add(new Members(texts(schema.path("required")),List.copyOf(required),members.toArray(Member[]::new),only));
      if(!closed && names==null && open==null)return;
      checks.add(new Both((value,at)->{
        if(value.isObject())for(var member:value.properties()){
          var wrong=member(member.getKey(),member.getValue(),at,properties,closed,names,patterns,open);
          if(wrong!=null)return wrong;
        }
        return null;
      },value->{
        if(only || !value.isObject())return true;
        for(var member:value.properties())
          if(!accepted(member.getKey(),member.getValue(),properties,closed,names,patterns,open))return false;
        return true;
      }));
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
        if(!value.isArray() || value.size()<2)return null;
        var seen=new HashSet<JsonNode>();
        for(var item:value)if(!seen.add(item))return at;
        return null;
      });
      if(document!=null && schema.has("contains")){
        var contained=rule(schema.get("contains"));
        checks.add((value,at)->{
          if(!value.isArray())return null;
          for(var item:value)if(contained.accepts(item))return null;
          return at;
        });
      }
      if(schema.has("items")){
        var rule=rule(schema.get("items"));
        checks.add(new Both((value,at)->{
          if(value.isArray())for(int i=0;i<value.size();i++){
            var wrong=rule.test(value.get(i),at.item(i));
            if(wrong!=null)return wrong;
          }
          return null;
        },value->{
          if(value.isArray())for(var item:value)if(!rule.passes(item))return false;
          return true;
        }));
      }
    }
  }

  private record Member(String name,boolean required,Rule rule){}
  /**
   * The named members.
   * @param others those that are only required
   * @param only no other member is accepted: the ordered check that follows tells which one is too many
   */
  private record Members(List<String> required,List<String> others,Member[] members,boolean only) implements Check {
    @Override public At test(JsonNode value,At at){
      if(!value.isObject())return null;
      for(String name:required)if(!value.has(name))return at.member(name);
      for(var member:members){
        var found=value.get(member.name);
        var wrong=found==null?null:member.rule.test(found,at.member(member.name));
        if(wrong!=null)return wrong;
      }
      return null;
    }
    @Override public boolean passes(JsonNode value){
      if(!value.isObject())return true;
      for(String name:others)if(!value.has(name))return false;
      int known=0;
      for(var member:members){
        var found=value.get(member.name);
        if(found==null?member.required:!member.rule.passes(found))return false;
        if(found!=null)known++;
      }
      return !only || known==value.size();
    }
  }

  /** The same answer as the next one, without a place. */
  private static boolean accepted(String name,JsonNode value,JsonNode properties,boolean closed,Rule names,Map<String,Rule> patterns,Rule open){
    if(names!=null && !names.passes(JsonNodeFactory.instance.textNode(name)))return false;
    boolean matched=properties.has(name);
    for(var pattern:patterns.entrySet())if(pattern(pattern.getKey()).matcher(name).find()){
      if(!pattern.getValue().passes(value))return false;
      matched=true;
    }
    return matched || !closed && (open==null || open.passes(value));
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

  /** The UTC instants that need no calendar, as nearly all are. For any other text the parser decides. */
  static boolean ordinary(String text){
    int length=text.length();
    if(length<20 || length==21 || length>30 || text.charAt(length-1)!='Z')return false;
    for(int i=0;i<length-1;i++){
      char expected=i<19?"0000-00-00T00:00:00".charAt(i):i==19?'.':'0',c=text.charAt(i);
      if(expected=='0'?c<'0' || c>'9':c!=expected)return false;
    }
    int month=pair(text,5),day=pair(text,8);
    return month>=1 && month<=12 && day>=1 && day<=28 && pair(text,11)<24 && pair(text,14)<60 && pair(text,17)<60;
  }
  private static int pair(String text,int at){return 10*(text.charAt(at)-'0')+text.charAt(at+1)-'0';}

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
