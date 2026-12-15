package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.text.Normalizer;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.function.Function;

/** Compare the exact wire value before constructing any native representation. */
final class LotValues {
  static final Set<String> READERS=Set.of("IDENTITY","TEXT_NFC_TRIM_V1","DECIMAL_DOT_V1","DECIMAL_COMMA_V1",
      "DATETIME_ISO_OFFSET_V1","VALUE_MAP_V1","VALUE_MAP_V2","INTEGER_V1","DATE_ISO_V1");

  static void type(JsonNode leaf,UdpPorts.PropertyRule rule,UdpPorts.SpatialProfile spatial){
    String type=rule.canonicalType().type();
    check(!rule.canonicalType().list());
    if("POINT_FROM_LAT_LON_V1".equals(leaf.at("/constructor/constructorId").asText())){
      check("geometry".equals(type) && spatial!=null && spatial.geometry()!=null);
      var g=spatial.geometry();
      check(g.sourceField().equals(rule.propertyIri()) && g.accessLabel().equals(rule.accessLabel())
          && "EPSG:4326".equals(g.expectedSourceCrs()) && g.canonicalSrid()==4326
          && (g.crsPolicy()==null || "XY".equals(g.crsPolicy().sourceAxisOrder())));
    }else if(leaf.has("nativeList")){
      check("LIST".equals(leaf.at("/nativeList/kind").asText())?"string".equals(type):"concept".equals(type));
    }else switch(str(leaf,"reader")){
      case "VALUE_MAP_V1","VALUE_MAP_V2" -> check("concept".equals(type));
      case "DECIMAL_DOT_V1","DECIMAL_COMMA_V1" -> check("decimal".equals(type));
      case "INTEGER_V1" -> check("integer".equals(type));
      case "DATE_ISO_V1" -> check("date".equals(type));
      case "DATETIME_ISO_OFFSET_V1" -> check("datetime".equals(type));
      default -> check("string".equals(type));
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
    if(missing(input))return null;
    String s=ValueWhitespace.trim(input.asText());
    try{
      return switch(reader){
        case "DECIMAL_COMMA_V1","DECIMAL_DOT_V1" -> decimal(reader,input);
        case "INTEGER_V1" -> s.matches("[+-]?[0-9]+")?JSON.valueToTree(new java.math.BigInteger(s).toString()):null;
        case "DATE_ISO_V1" -> JSON.valueToTree(java.time.LocalDate.parse(s).toString());
        case "DATETIME_ISO_OFFSET_V1" -> JSON.valueToTree(OffsetDateTime.parse(s).toInstant().toString());
        case "TEXT_NFC_TRIM_V1" -> input.isTextual()?JSON.valueToTree(Normalizer.normalize(s,Normalizer.Form.NFC)):null;
        case "IDENTITY" -> input.isTextual()?input:null;
        default -> throw invalid();
      };
    }catch(java.time.DateTimeException invalid){return null;}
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
      var value=scalar(str(arg,"reader"),input);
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
