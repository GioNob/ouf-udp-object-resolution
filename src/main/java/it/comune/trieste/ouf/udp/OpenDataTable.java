package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.OpenDataRule.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.*;
import it.comune.trieste.ouf.udp.LotOverview.*;

/** One pinned read. No authority comes from the requested rule or from values in a row. */
record OpenDataTable(String classIri,Map<Key,Field> fields) {
  /** The reserved local keys have no property. One closed field for all of them, so that their
   * signals are counted and can be accepted like those of any other reserved column. */
  static final Key LOCAL_KEY=new Key("record","urn:ouf:csv:local-key:v1");
  OpenDataTable {
    require(iri(classIri));
    for(var key:fields.keySet())require(iri(key.iri()));
    var all=new HashMap<>(fields);
    all.put(LOCAL_KEY,new Field("string",false,null));
    fields=Map.copyOf(all);
  }

  /** Missing entry = unknown. An unavailable index must throw, never simulate an unknown. */
  interface Vocabulary { Entry lookup(String iri); }
  record Entry(String label,LocalDate until) {
    Entry {require(OpenDataConfig.plain(label));}
    static Entry official(JsonNode concept,LocalDate until){
      var label=ConceptLabels.official(concept).orElseThrow(()->new IllegalStateException("UDP_LABEL_UNAVAILABLE"));
      return new Entry(label.path(label.has("value")?"value":"text").asText(),until);
    }
  }

  record Field(String type,boolean open,Vocabulary vocabulary,Term term) {
    Field(String type,boolean open,Vocabulary vocabulary){this(type,open,vocabulary,null);}
    Field {
      require(CanonicalValueType.BASE.containsValue(type) && ("concept".equals(type)==(vocabulary!=null)));
    }
    boolean controlled(){return vocabulary!=null;}
    String datatype(){
      if(term!=null && term.datatype()!=null)return term.datatype();
      return switch(type){
        case "geometry" -> "http://www.opengis.net/ont/geosparql#wktLiteral";
        case "datetime" -> CanonicalValueType.XSD+"dateTime";
        default -> CanonicalValueType.XSD+type;
      };
    }
  }

  /** The installed paths, including intermediate and inverse hops, must all be open in 512. */
  static OpenDataTable from(JsonNode mapping,Visibility.Open visibility,Map<Key,Vocabulary> vocabularies){
    return from(mapping,visibility,vocabularies,null);
  }

  static OpenDataTable from(JsonNode mapping,Visibility.Open visibility,Map<Key,Vocabulary> vocabularies,OpenDataRule rule){
    var layout=layout(mapping,visibility,rule);
    var fields=new HashMap<Key,Field>();
    for(var entry:layout.entrySet()){
      var key=entry.getKey();
      var field=entry.getValue();
      if("concept".equals(field.type()) && !vocabularies.containsKey(key))
        throw new IllegalStateException("UDP_VOCABULARY_UNAVAILABLE");
      fields.put(key,new Field(field.type(),field.open(),vocabularies.get(key),field.term()));
    }
    String root=null;
    for(var p:mapping.path("projections"))
      if("record".equals(p.path("node").asText()) && p.path("step").asInt()==0)
        root=LotContract.str(p,"classIri");
    return new OpenDataTable(root,fields);
  }

  record Definition(String type,boolean open,Term term) {}

  /** Check the installed transformation and the whole path, also on reads that need no concept values. */
  static Map<Key,Definition> layout(JsonNode mapping,Visibility.Open visibility,OpenDataRule rule){
    var nodes=LotContract.index(mapping.get("nodes"),"id");
    var fields=new HashMap<Key,Definition>();
    var terms=new HashMap<Key,Term>();
    if(rule!=null)for(var column:rule.columns())if(column.term()!=null)terms.put(column.key(),column.term());
    for(var leaf:mapping.path("include")){
      if(CsvLocalKey.technical(leaf))continue;
      var target=leaf.get("target");
      var key=new Key(LotContract.str(target,"node"),LotContract.str(target,"propertyIri"));
      boolean open=visibility.columns().contains(key.iri());
      var seen=new HashSet<String>();
      for(String id=key.node();!"record".equals(id);){
        var node=nodes.get(id);
        require(node!=null && seen.add(id) && !node.path("path").isEmpty());
        for(var hop:node.get("path"))open&=visibility.links().contains(LotContract.str(hop,"propertyIri"));
        id=LotContract.str(node,"parent");
      }
      var type=LotValues.output(leaf);
      var term=terms.get(key);
      if(term!=null){
        require(term.publicationSetId().equals(mapping.at("/model/catalog/publicationSetId").textValue()));
        if(term.vocabularyRef()!=null){
          var code=leaf.at("/codelist/rule");
          var scheme=code.has("vocabulary")?code.at("/vocabulary/schemeIri"):code.at("/target/schemeIri");
          require("concept".equals(type) && term.vocabularyRef().equals(scheme.textValue())
              && term.publicationSetId().equals(code.path("publicationSetId").textValue()));
        }else require(term.datatype().equals(CanonicalValueType.XSD+type));
      }
      require(fields.put(key,new Definition(type,open,term))==null);
    }
    if(rule!=null)for(var column:rule.columns()){
      var field=fields.get(column.key());
      if(field==null || !field.open())throw new IllegalArgumentException("COLUMN_NOT_OPEN");
    }
    return fields;
  }

  /** Source text is internal only. The second component is the approved reader's output, null on failure.
   * The third is the linked object the value belongs to: null on the row itself, or when nothing was reached. */
  record Cell(String source,JsonNode read,UUID object) {
    Cell {source=source==null?"":source;}
    Cell(String source,JsonNode read){this(source,read,null);}
    static Cell scalar(String reader,String raw){
      var value=LotValues.lotScalar(reader,LotContract.JSON.valueToTree(raw));
      return new Cell(raw,value==null?null:LotValues.nativeValue(value));
    }
    @Override public String toString(){return "Cell";}
  }

  record End(Position position,UUID object) {}
  /** One approved step between two objects. The class is that of the object it reaches.
   * @param row whether that object is itself a row of the table
   * @param teller the other row that must leave for this link to leave, null when this one says it all */
  record Link(Position at,UUID from,Step step,UUID to,String classIri,boolean row,UUID teller) {
    Link(Position at,UUID from,Step step,UUID to,String classIri,boolean row){this(at,from,step,to,classIri,row,row?to:null);}
    End start(){return new End(at,from);}
    End end(){return new End(step.end(),to);}
  }

  /** Include reserved and unselected fields. Local keys have no public IRI. The links go from the
   * row outwards. What no link reaches may hold the row back, but never leaves with it. */
  record Row(UUID id,Map<Key,List<Cell>> values,Map<String,String> localKeys,List<Link> links) {
    Row(UUID id,Map<Key,List<Cell>> values,Map<String,String> localKeys){this(id,values,localKeys,List.of());}
    Row(UUID id,Map<Key,List<Cell>> values){this(id,values,Map.of());}
    @Override public String toString(){return "Row";}
  }

  record Value(String text,String uri,String until) {
    String identity(){return uri.isEmpty()?text:uri;}
    @Override public String toString(){return "Value";}
  }

  static Value recognized(Field field,Cell cell){
    JsonNode read=cell.read();
    if(LotValues.missing(read))return null;
    if(field.controlled()){
      if(!read.isTextual() || !iri(read.textValue()))return null;
      var entry=field.vocabulary().lookup(read.textValue());
      return entry==null?null:new Value(entry.label(),read.textValue(),Objects.toString(entry.until(),""));
    }
    if("geometry".equals(field.type()))return point(read);
    if(!read.isValueNode() || "string".equals(field.type()) && !read.isTextual())return null;
    // DecimalNode.asText() can emit an exponent, which is not an xsd:decimal lexical form.
    String text;
    if("decimal".equals(field.type()) && read.isNumber()){
      var exact=LotValues.decimal("DECIMAL_DOT_V1",read);
      if(exact==null)return null;
      text=exact.get("decimal").textValue();
    }else text=read.asText();
    if(("date".equals(field.type()) || "datetime".equals(field.type())) && text.startsWith("0000-"))return null;
    try{
      CanonicalValueType.validateBase(field.type(),read.isBoolean()?read.booleanValue():text,(crs,geo)->{});
    }catch(IllegalArgumentException invalid){return null;}
    return new Value(text,"","");
  }

  private static Value point(JsonNode read){
    var xy=read.at("/geoJson/coordinates");
    if(!"EPSG:4326".equals(read.path("crs").asText()) || !"Point".equals(read.at("/geoJson/type").asText())
        || !xy.isArray() || xy.size()!=2 || !xy.get(0).isNumber() || !xy.get(1).isNumber())return null;
    if(!Double.isFinite(xy.get(0).doubleValue()) || !Double.isFinite(xy.get(1).doubleValue()))return null;
    BigDecimal lon=xy.get(0).decimalValue(),lat=xy.get(1).decimalValue();
    if(lon.abs().compareTo(BigDecimal.valueOf(180))>0 || lat.abs().compareTo(BigDecimal.valueOf(90))>0)return null;
    return new Value("POINT("+lon.stripTrailingZeros().toPlainString()+" "+lat.stripTrailingZeros().toPlainString()+")","","");
  }
}
