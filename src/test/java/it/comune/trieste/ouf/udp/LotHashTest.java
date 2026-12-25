package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.math.*;
import java.util.*;
import org.junit.jupiter.api.*;

/** The hash of a value that is written directly is the one of its canonical tree, and it refuses the same values. */
class LotHashTest {
  /** One pass for each step: the tree, its check, its text. */
  static String reference(Object value){
    JsonNode tree=value instanceof JsonNode node?node:JSON.valueToTree(value);
    safe(tree,0);
    var out=new StringBuilder();
    ApiObservation.appendCanonical(tree,out);
    return HistoricalContractCatalog.hash(out.toString());
  }
  private static void safe(JsonNode n,int depth){
    check(depth<=96 && !n.isMissingNode());
    if(n.isNumber())check(n.isIntegralNumber() && n.canConvertToLong()
        && n.longValue()>=-9007199254740991L && n.longValue()<=9007199254740991L);
    if(n.isTextual())unicode(n.textValue());
    n.fieldNames().forEachRemaining(LotHashTest::unicode);
    n.forEach(v->safe(v,depth+1));
  }
  private static void unicode(String s){
    for(int i=0;i<s.length();i++)if(Character.isSurrogate(s.charAt(i))){
      check(Character.isHighSurrogate(s.charAt(i)) && i+1<s.length() && Character.isLowSurrogate(s.charAt(i+1)));
      i++;
    }
  }
  private static String answer(java.util.function.Function<Object,String> hash,Object value){
    try{return hash.apply(value);}
    catch(RuntimeException | StackOverflowError refused){return refused.getClass().getSimpleName()+" "+refused.getMessage();}
  }
  private static void same(Object value){
    assertThat(answer(LotContract::hash,value)).as(String.valueOf(value)).isEqualTo(answer(LotHashTest::reference,value));
  }

  private static final List<String> TEXTS=List.of("","a","\u0000","\u001f\n\r\t\b\f","\"\\/","\u007f\u0080\u00e0","\ud83d\ude00","\ud83d","\ude00x","\ue000","\uffff","\u2028",
      "a longer text without anything special");

  private final Random random=new Random(481);
  private String text(){return TEXTS.get(random.nextInt(TEXTS.size()))+(random.nextInt(3)==0?random.nextInt(50):"");}
  private Object value(int depth){
    var nodes=JsonNodeFactory.instance;
    int kind=random.nextInt(depth>4?14:20);
    return switch(kind){
      case 0 -> null;
      case 1 -> random.nextInt();
      case 2 -> random.nextLong(-9007199254740993L,9007199254740994L);
      case 3 -> random.nextBoolean();
      case 4 -> nodes.nullNode();
      case 5 -> nodes.numberNode(random.nextInt(4)==0?Long.MAX_VALUE:random.nextInt());
      case 6 -> nodes.textNode(text());
      case 7 -> nodes.booleanNode(random.nextBoolean());
      case 8 -> random.nextInt(20)==0?(Object)1.5:text();
      case 9 -> random.nextInt(20)==0?new BigDecimal("2"):text();
      case 10 -> random.nextInt(20)==0?MissingNode.getInstance():text();
      case 11 -> random.nextInt(20)==0?nodes.numberNode(new BigInteger("7")):text();
      case 12 -> random.nextInt(20)==0?UUID.nameUUIDFromBytes(new byte[]{1}):text();
      case 13 -> random.nextInt(20)==0?nodes.numberNode((short)3):text();
      case 14,15 -> {
        var list=new ArrayList<Object>();
        for(int i=random.nextInt(5);i>0;i--)list.add(value(depth+1));
        yield list;
      }
      case 16,17 -> {
        var map=new LinkedHashMap<String,Object>();
        for(int i=random.nextInt(5);i>0;i--)map.put(text(),value(depth+1));
        yield map;
      }
      default -> tree(depth+1);
    };
  }
  private JsonNode tree(int depth){
    if(random.nextBoolean()){
      var array=JSON.createArrayNode();
      for(int i=random.nextInt(5);i>0;i--)array.add(leaf(depth));
      return array;
    }
    var object=JSON.createObjectNode();
    for(int i=random.nextInt(6);i>0;i--)object.set(text(),leaf(depth));
    return object;
  }
  private JsonNode leaf(int depth){
    if(depth<6 && random.nextInt(3)==0)return tree(depth+1);
    return switch(random.nextInt(5)){
      case 0 -> NullNode.getInstance();
      case 1 -> LongNode.valueOf(random.nextLong(-9007199254740992L,9007199254740993L));
      case 2 -> BooleanNode.TRUE;
      default -> TextNode.valueOf(text());
    };
  }

  @Test void everyValueHasTheHashOfItsTree(){
    for(int i=0;i<60_000;i++)same(value(0));
  }

  @Test void theLimitsAreTheSame(){
    for(int depth:List.of(94,95,96,97,98,200)){
      Object lists="x";
      JsonNode nodes=TextNode.valueOf("x");
      for(int i=0;i<depth;i++){
        lists=i%2==0?List.of(lists):Map.of("k",lists);
        nodes=i%2==0?JSON.createArrayNode().add(nodes):JSON.createObjectNode().set("k",nodes);
      }
      same(lists);
      same(nodes);
      same(List.of(nodes));
    }
    for(long edge:new long[]{9007199254740991L,9007199254740992L,-9007199254740991L,-9007199254740992L,Long.MIN_VALUE}){
      same(edge);
      same(LongNode.valueOf(edge));
      same(List.of(LongNode.valueOf(edge)));
    }
    same(MissingNode.getInstance());
    same(JsonNodeFactory.instance.binaryNode(new byte[]{1,2}));
    same(Collections.singletonMap(null,"x"));
    same(Map.of(1,"x"));
    same(new String[]{"b","a"});
    same(Set.of("one"));
  }

  @Test void theRowOfALotIsTheHashOfItsPlace(){
    for(int i=0;i<2_000;i++){
      var lot=JSON.createObjectNode().put("lotId",text()).put("sequenceNo",random.nextInt());
      var bundle=JSON.createObjectNode();
      var source=bundle.putObject("source");
      if(random.nextInt(10)>0)source.put("unitProfileRef",text());
      var payload=JSON.createObjectNode();
      payload.putObject("lotOccurrence").put("ordinal",random.nextInt(1_000)).put("group",text()).put("node","n").put("step",0).putArray("indices");
      LotOccurrence parsed;
      try{parsed=LotOccurrence.parse(payload);}
      catch(RuntimeException refused){continue;}
      var unit=bundle.at("/source/unitProfileRef");
      assertThat(answer(x->parsed.row(lot,bundle),null))
          .isEqualTo(answer(LotHashTest::reference,Arrays.asList(lot,unit,parsed.group(),parsed.ordinal())));
    }
  }
}
