package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.text.Normalizer;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.time.format.ResolverStyle;
import java.util.*;
import java.util.function.Function;
import java.util.regex.Pattern;

/** Compare the exact wire value before constructing any native representation. */
final class LotValues {
  static final Set<String> READERS=Set.of("IDENTITY","TEXT_NFC_TRIM_V1","INTEGER_V1","INTEGER_GROUP_DOT_V1",
      "DECIMAL_DOT_V1","DECIMAL_COMMA_V1","DECIMAL_GROUP_DOT_COMMA_V1","DECIMAL_GROUP_COMMA_DOT_V1",
      "BOOLEAN_IT_V1","DATE_ISO_V1","DATE_DMY_V1","DATE_DMY_DASH_V1","DATETIME_ISO_OFFSET_V1",
      "DATETIME_LOCAL_ROME_V1","VALUE_MAP_V1","VALUE_MAP_V2");
  private static final Pattern INTEGER=Pattern.compile("[+-]?[0-9]+");
  private static final Pattern GROUP_DOT=Pattern.compile("[+-]?[0-9]{1,3}(?:\\.[0-9]{3})*+");
  private static final Pattern GROUP_IT=Pattern.compile(GROUP_DOT+"(?:,[0-9]+)?");
  private static final Pattern GROUP_EN=Pattern.compile("[+-]?[0-9]{1,3}(?:,[0-9]{3})*+(?:\\.[0-9]+)?");
  private static final DateTimeFormatter DMY=DateTimeFormatter.ofPattern("dd/MM/uuuu",Locale.ROOT)
      .withResolverStyle(ResolverStyle.STRICT);
  private static final DateTimeFormatter DMY_DASH=DateTimeFormatter.ofPattern("dd-MM-uuuu",Locale.ROOT)
      .withResolverStyle(ResolverStyle.STRICT);
  private static final ZoneId ROME=ZoneId.of("Europe/Rome");
  private static final Pattern LOCAL=Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}(?::[0-9]{2})?");
  private static final Pattern OFFSET=Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}"
      +"(?::[0-9]{2}(?:\\.[0-9]{1,9})?)?(?:Z|[+-][0-9]{2}:[0-9]{2})");

  static String output(JsonNode leaf){
    if(CodelistValueVerifier.controlled(leaf)){
      check("VALUE_MAP_V2".equals(str(leaf,"reader")) && !leaf.has("constructor") && !leaf.has("nativeList"));
      return "concept";
    }
    if("POINT_FROM_LAT_LON_V1".equals(leaf.at("/constructor/constructorId").asText()))return "geometry";
    if(leaf.has("nativeList"))return "LIST".equals(leaf.at("/nativeList/kind").asText())?"string":"concept";
    String reader=str(leaf,"reader");
    check(READERS.contains(reader));
    return "VALUE_MAP_V2".equals(reader)?"concept":PublishedValueTypes.READER_TYPES.get(reader);
  }

  static void type(JsonNode leaf,UdpPorts.PropertyRule rule,UdpPorts.SpatialProfile spatial){
    String type=rule.canonicalType().type();
    check(!rule.canonicalType().list() && type.equals(output(leaf)));
    if("POINT_FROM_LAT_LON_V1".equals(leaf.at("/constructor/constructorId").asText())){
      check("geometry".equals(type) && spatial!=null && spatial.geometry()!=null);
      var g=spatial.geometry();
      check(g.sourceField().equals(rule.propertyIri()) && g.accessLabel().equals(rule.accessLabel())
          && "EPSG:4326".equals(g.expectedSourceCrs()) && g.canonicalSrid()==4326
          && (g.crsPolicy()==null || "XY".equals(g.crsPolicy().sourceAxisOrder())));
    }
  }

  static boolean missing(JsonNode v){
    return v==null || v.isNull() || v.isMissingNode() || v.isTextual() && ValueWhitespace.trim(v.asText()).isEmpty();
  }

  static JsonNode decimal(String reader,JsonNode input){
    if(missing(input))return null;
    if(input.isNumber()){
      var number=input.decimalValue().stripTrailingZeros();
      if(number.scale()>18 || (long)number.precision()+Math.max(0L,-(long)number.scale())>38)return null;
      return JSON.createObjectNode().put("decimal",number.toPlainString());
    }
    boolean exact=input.isObject();
    if(exact)check(input.size()==1 && input.path("decimal").isTextual());
    String raw=exact?str(input,"decimal"):ValueWhitespace.trim(input.asText());
    if(input.isTextual() && raw.length()>256)return null;
    boolean comma=!exact && reader.equals("DECIMAL_COMMA_V1");
    if(!raw.matches(comma?"[+-]?[0-9]+(,[0-9]+)?":"[+-]?[0-9]+([.][0-9]+)?"))return null;
    var number=new BigDecimal(raw.replace(',','.')).stripTrailingZeros();
    if(number.scale()>18 || number.precision()+Math.max(0,-number.scale())>38)return null;
    String canonical=number.toPlainString();
    if(exact)check(canonical.equals(raw));
    return JSON.createObjectNode().put("decimal",canonical);
  }

  static JsonNode scalar(String reader,JsonNode input){
    if(input==null || input.isNull() || input.isMissingNode())return null;
    if("IDENTITY".equals(reader))return input;
    if(!input.isTextual())return null;
    String raw=input.textValue();
    if("TEXT_NFC_TRIM_V1".equals(reader))raw=Normalizer.normalize(raw,Normalizer.Form.NFC);
    String s=ValueWhitespace.trim(raw);
    if(s.isEmpty())return null;
    try{
      return switch(reader){
        case "DECIMAL_COMMA_V1","DECIMAL_DOT_V1" -> decimal(reader,input);
        case "DECIMAL_GROUP_DOT_COMMA_V1","DECIMAL_GROUP_COMMA_DOT_V1" -> {
          boolean it="DECIMAL_GROUP_DOT_COMMA_V1".equals(reader);
          if(!(it?GROUP_IT:GROUP_EN).matcher(s).matches())yield null;
          String digits=it?s.replace(".","").replace(',','.'):s.replace(",","");
          yield JSON.createObjectNode().put("decimal",new BigDecimal(digits).stripTrailingZeros().toPlainString());
        }
        case "INTEGER_V1","INTEGER_GROUP_DOT_V1" -> {
          var pattern="INTEGER_V1".equals(reader)?INTEGER:GROUP_DOT;
          yield pattern.matcher(s).matches()?JSON.valueToTree(new BigInteger(s.replace(".","")).toString()):null;
        }
        case "BOOLEAN_IT_V1" -> switch(s.toLowerCase(Locale.ROOT)){
          case "sì","si","s","vero","v","true","1" -> JSON.getNodeFactory().booleanNode(true);
          case "no","n","falso","f","false","0" -> JSON.getNodeFactory().booleanNode(false);
          default -> null;
        };
        case "DATE_ISO_V1","DATE_DMY_V1","DATE_DMY_DASH_V1" -> {
          if(s.length()!=10)yield null;
          var date=LocalDate.parse(s,switch(reader){
            case "DATE_DMY_V1" -> DMY;
            case "DATE_DMY_DASH_V1" -> DMY_DASH;
            default -> DateTimeFormatter.ISO_LOCAL_DATE;
          });
          // ConfiguredValueTransform permits year zero only in the dash form of these dates.
          yield date.getYear()==0 && !"DATE_DMY_DASH_V1".equals(reader)?null:JSON.valueToTree(date.toString());
        }
        case "DATETIME_ISO_OFFSET_V1" -> OFFSET.matcher(s).matches()
            ?JSON.valueToTree(OffsetDateTime.parse(s).toInstant().toString()):null;
        case "DATETIME_LOCAL_ROME_V1" -> {
          if(!LOCAL.matcher(s).matches())yield null;
          var local=LocalDateTime.parse(s.replace(' ','T'));
          var offsets=ROME.getRules().getValidOffsets(local);
          yield offsets.size()==1?JSON.valueToTree(local.toInstant(offsets.getFirst()).toString()):null;
        }
        case "TEXT_NFC_TRIM_V1" -> JSON.valueToTree(s);
        default -> throw invalid();
      };
    }catch(DateTimeException | NumberFormatException invalid){return null;}
  }

  // Ingestion LotCells omits blank cells before reading and bounds decimals on the wire.
  static JsonNode lotScalar(String reader,JsonNode input){
    if(missing(input))return null;
    if(!input.isTextual()){
      if("DECIMAL_DOT_V1".equals(reader) || "DECIMAL_COMMA_V1".equals(reader))return decimal(reader,input);
      if("INTEGER_V1".equals(reader) && input.isIntegralNumber())return JSON.valueToTree(input.asText());
      return null;
    }
    var value=scalar(reader,input);
    if(value!=null && reader.startsWith("DECIMAL_GROUP_"))return decimal(reader,value);
    return value;
  }

  /** What a key of a CSV compares. A value written in another format is the same value. Null for a geometry. */
  static String keyType(String reader){
    return switch(reader){
      case "IDENTITY","TEXT_NFC_TRIM_V1","VALUE_MAP_V1","VALUE_MAP_V2" -> "TEXT";
      case "INTEGER_V1","INTEGER_GROUP_DOT_V1",
          "DECIMAL_DOT_V1","DECIMAL_COMMA_V1","DECIMAL_GROUP_DOT_COMMA_V1","DECIMAL_GROUP_COMMA_DOT_V1" -> "NUMBER";
      case "BOOLEAN_IT_V1" -> "BOOLEAN";
      case "DATE_ISO_V1","DATE_DMY_V1","DATE_DMY_DASH_V1" -> "DATE";
      case "DATETIME_ISO_OFFSET_V1","DATETIME_LOCAL_ROME_V1" -> "INSTANT";
      default -> null;
    };
  }

  /** One part of a key as in the identities of ouf.csv-version.v1, null when the cell cannot be read. */
  static JsonNode keyPart(String reader,JsonNode input){
    String type=keyType(reader);
    check(type!=null);
    var value=type.equals("TEXT")?scalar("TEXT_NFC_TRIM_V1",input):lotScalar(reader,input);
    return value==null?null:typedPart(reader,value);
  }

  /** Keep the value read by the declared reader for ordinary lots. */
  static JsonNode typedPart(String reader,JsonNode value){
    String type=keyType(reader);
    check(type!=null);
    return JSON.createObjectNode().put("type",type).set("value",value.has("decimal")?value.get("decimal"):value);
  }

  static JsonNode construct(JsonNode spec,Function<String,JsonNode> raw){
    return evaluate(spec,raw).value();
  }

  // An empty join is a successful null result. An invalid input or incomplete point is not.
  record Construction(JsonNode value,boolean formatError){}
  static Construction evaluate(JsonNode spec,Function<String,JsonNode> raw){
    var values=new LinkedHashMap<String,JsonNode>();
    var parts=new ArrayList<String>();
    for(var arg:spec.get("inputs")){
      var input=raw.apply(str(arg,"fieldName"));
      if(missing(input))continue;
      var value=lotScalar(str(arg,"reader"),input);
      if(value==null)return new Construction(null,true);
      if("part".equals(str(arg,"role")))parts.add(value.textValue());
      else check(values.put(str(arg,"role"),value)==null);
    }
    if("TEXT_JOIN_V1".equals(str(spec,"constructorId")))
      return new Construction(parts.isEmpty()?null:JSON.valueToTree(String.join(spec.at("/params/separator").textValue(),parts)),false);
    if(values.size()!=2)return new Construction(null,true);
    var lon=values.get("lon");
    var lat=values.get("lat");
    if(number(lon).abs().compareTo(BigDecimal.valueOf(180))>0 || number(lat).abs().compareTo(BigDecimal.valueOf(90))>0)
      return new Construction(null,true);
    return new Construction(JSON.valueToTree(Map.of("type","Point","coordinates",List.of(lon,lat))),false);
  }
  private static BigDecimal number(JsonNode node){return new BigDecimal(str(node,"decimal"));}

  static JsonNode nativeValue(JsonNode value){
    if(value.has("decimal"))return value.get("decimal");
    if(!"Point".equals(value.path("type").asText()))return value;
    var result=JSON.createObjectNode().put("crs","EPSG:4326");
    result.putObject("geoJson").put("type","Point").putArray("coordinates")
        .add(number(value.at("/coordinates/0"))).add(number(value.at("/coordinates/1")));
    return result;
  }
}
