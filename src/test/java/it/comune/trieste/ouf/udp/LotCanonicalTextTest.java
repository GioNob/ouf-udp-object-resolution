package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.math.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The faster reading, writing and validation of a message, against the general rules they replace. */
class LotCanonicalTextTest {
  private static final JsonNodeFactory NODES=JsonNodeFactory.instance;

  /** RFC 8785 written for clarity: ordered names, shortest digits of the double, only the compulsory escapes. */
  private static String reference(JsonNode node){
    if(node.isObject()){
      var names=new TreeSet<String>();
      node.fieldNames().forEachRemaining(names::add);
      var members=new ArrayList<String>();
      for(String name:names)members.add(reference(NODES.textNode(name))+":"+reference(node.get(name)));
      return "{"+String.join(",",members)+"}";
    }
    if(node.isArray()){
      var items=new ArrayList<String>();
      node.forEach(item->items.add(reference(item)));
      return "["+String.join(",",items)+"]";
    }
    if(node.isNumber()){
      double value=node.doubleValue();
      return value==0?"0":(value<0?"-":"")+BigDecimal.valueOf(Math.abs(value)).stripTrailingZeros().toPlainString();
    }
    if(!node.isTextual())return node.asText();
    var out=new StringBuilder("\"");
    for(char c:node.textValue().toCharArray())out.append(switch(c){
      case '"' -> "\\\"";
      case '\\' -> "\\\\";
      case '\b' -> "\\b";
      case '\t' -> "\\t";
      case '\n' -> "\\n";
      case '\f' -> "\\f";
      case '\r' -> "\\r";
      default -> c<32?String.format("\\u%04x",(int)c):String.valueOf(c);
    });
    return out.append('"').toString();
  }

  private static final String[] PIECES={"a","Zona 12"," ","\"","\\","/","\b","\t","\n","\f","\r","\0","\u001f","\u007f","\u00e0","\u20ac",
      "\u2028","\ufffd","\uffff","\ud83d\ude00","\ud800\udc00","\udbff\udfff"};
  private static final long[] NUMBERS={0,1,-1,9,10,100,120,-9007199254740991L,9007199254740991L,9007199254740990L,2147483647,2147483648L,
      -2147483648,4503599627370497L,1000000000000000L};

  private static String text(Random random){
    var out=new StringBuilder();
    for(int n=random.nextInt(6);n>0;n--)out.append(PIECES[random.nextInt(PIECES.length)]);
    return out.toString();
  }

  private static JsonNode any(Random random,int depth){
    return switch(random.nextInt(depth>4?5:8)){
      case 0,1 -> NODES.textNode(text(random));
      case 2 -> {
        long value=NUMBERS[random.nextInt(NUMBERS.length)];
        yield value==(int)value && random.nextBoolean()?NODES.numberNode((int)value):NODES.numberNode(value);
      }
      case 3 -> NODES.booleanNode(random.nextBoolean());
      case 4 -> NODES.nullNode();
      case 5 -> {
        var array=NODES.arrayNode();
        for(int n=random.nextInt(4);n>0;n--)array.add(any(random,depth+1));
        yield array;
      }
      default -> {
        var object=NODES.objectNode();
        for(int n=random.nextInt(6);n>0;n--)object.set(text(random),any(random,depth+1));
        yield object;
      }
    };
  }

  @Test void theTextIsTheOneOfTheGeneralRule(){
    var random=new Random(445);
    for(int n=0;n<20_000;n++){
      var node=any(random,0);
      String text=canonicalText(node);
      assertThat(text).isEqualTo(reference(node));
      assertThat(hash(node)).isEqualTo(RuntimeLakeApi.hash(text.getBytes(StandardCharsets.UTF_8)));
      // What is stored is this text: it must give back the content that was received.
      assertThat(canonicalText(read(text))).isEqualTo(text);
    }
  }

  @Test void numbersBeyondTheSafeIntervalKeepTheRuleOfTheDouble(){
    var value=new BigInteger("9007199254740993");
    for(var node:List.of(NODES.numberNode(value.longValue()),NODES.numberNode(value)))
      assertThat(canonicalText(node)).isEqualTo("9007199254740992");
    assertThat(canonicalText(NODES.numberNode(Long.MIN_VALUE))).isEqualTo("-9223372036854776000");
  }

  @ParameterizedTest @ValueSource(strings={"80","c0af","e282","eda080","f4908080","ff","22c3","e0809f"})
  void malformedBytesAreRefusedLikeTheStrictDecoder(String hex){
    var bytes=("{\"k\":\"?\"}").getBytes(StandardCharsets.UTF_8);
    var wrong=HexFormat.of().parseHex(hex);
    var body=ByteBuffer.allocate(bytes.length-1+wrong.length).put(bytes,0,6).put(wrong).put(bytes,7,bytes.length-7).array();
    assertThatThrownBy(()->StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(body)))
        .isInstanceOf(java.nio.charset.CharacterCodingException.class);
    assertThatThrownBy(()->decode(body)).isInstanceOf(IllegalArgumentException.class).hasMessage("UDP_LOT_INVALID");
  }

  @Test void aGenuineReplacementCharacterIsText(){
    assertThat(read("{\"k\":\"a\ufffdb\"}").get("k").textValue()).isEqualTo("a\ufffdb");
  }

  @ParameterizedTest @CsvSource({"\\ud83d\\ude00,true","\\ud83d,false","\\ude00,false","\\ude00\\ud83d,false","\\ud83dx,false","x\\ud83d\\ud83d\\ude00,false"})
  void onlyPairedSurrogatesAreText(String escaped,boolean valid){
    for(String body:List.of("[\""+escaped+"\"]","{\""+escaped+"\":1}")){
      if(valid)assertThat(read(body)).isNotNull();
      else assertThatThrownBy(()->read(body)).isInstanceOf(IllegalArgumentException.class);
    }
  }

  @ParameterizedTest @CsvSource(delimiter='|',quoteCharacter='`',value={
      "{'$ref':'#/$defs/x','$defs':{'x':{'type':'string'}}}|'a'|1",
      "{'oneOf':[{'type':'string'},{'minLength':2}]}|'a'|'ab'",
      "{'type':['string','null']}|null|1",
      "{'not':{'type':'string'}}|1|'a'",
      "{'maximum':3}|3|4",
      "{'minimum':3}|3|2",
      "{'const':{'a':1}}|{'a':1}|{'a':2}",
      "{'enum':['a',null]}|null|'b'",
      "{'minLength':2}|'ab'|'a'",
      "{'maxLength':1}|'\ud83d\ude00'|'ab'",
      "{'pattern':'^a+$'}|'aa'|'ab'",
      "{'format':'date-time'}|'2026-01-02T03:04:05Z'|'2026-01-02'",
      "{'format':'date'}|'2026-01-02'|'2026-02-30'",
      "{'minProperties':1}|{'a':1}|{}",
      "{'dependentRequired':{'a':['b']}}|{'b':1}|{'a':1}",
      "{'required':['a']}|{'a':null}|{}",
      "{'properties':{'a':{'type':'string'}},'additionalProperties':false}|{'a':'x'}|{'b':'x'}",
      "{'additionalProperties':{'type':'string'}}|{'a':'x'}|{'a':1}",
      "{'propertyNames':{'maxLength':1}}|{'a':1}|{'ab':1}",
      "{'items':{'type':'string'}}|['a']|[1]",
      "{'minItems':1}|[1]|[]",
      "{'maxItems':1}|[1]|[1,2]",
      "{'uniqueItems':true}|[1,2]|[1,1]",
      "{'contains':{'type':'string'}}|[1,'a']|[1]",
      "{'allOf':[{'type':'string'},{'minLength':2}]}|'ab'|'a'",
      "{'if':{'type':'string'},'then':{'minLength':2}}|1|'a'",
      "{'anyOf':[{'type':'string'},{'type':'null'}]}|null|1"})
  void everyKeywordOfTheSchemasStillCounts(String schema,String good,String bad){
    var validator=new FrozenContractValidator(JSON);
    var rule=read(schema.replace('\'','"'));
    validator.validateDocument(rule,read(good.replace('\'','"')));
    var wrong=read(bad.replace('\'','"'));
    assertThatThrownBy(()->validator.validateDocument(rule,wrong)).isInstanceOf(FrozenContractValidator.ContractViolation.class);
  }

  @ParameterizedTest @CsvSource(delimiter='|',quoteCharacter='`',value={
      "{'a':1}|$.a",
      "{'a':'x','list':[{'a':'x'},{'a':'x','list':[{}]}]}|$.list[1].list[0].a",
      "{'a':'x','b':1,'c':1}|$.b",
      "{'list':1,'b':1}|$.a",
      "{'a':'x','one':'both'}|$.one"})
  void aRecursiveSchemaReportsTheFirstWrongPlace(String body,String place){
    var rules=new FrozenContractValidator(JSON).document(read("""
        {'$ref':'#/$defs/node','$defs':{'node':{'type':'object','required':['a'],'additionalProperties':false,'properties':{
          'a':{'type':'string'},'one':{'oneOf':[{'type':'string'},{'const':'both'}]},
          'list':{'type':'array','items':{'$ref':'#/$defs/node'}}}}}}
        """.replace('\'','"')));
    var wrong=read(body.replace('\'','"'));
    // The rules of a node are read at its first value: the second answer must be the same.
    for(int n=0;n<2;n++)assertThatThrownBy(()->rules.validate(wrong))
        .isInstanceOfSatisfying(FrozenContractValidator.ContractViolation.class,e->{
          assertThat(e.safeCode()).isEqualTo("UDP_CONTRACT_INVALID");
          assertThat(e.paths()).containsExactly(place);
        });
    rules.validate(read("{\"a\":\"x\",\"list\":[{\"a\":\"y\"}]}"));
  }
}
