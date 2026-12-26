package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.OpenDataSignals.Signal;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** Closed rule. Only the enclosing event owns the revision and the namespace of table names. */
record OpenDataRule(String name,String title,String description,String theme,String frequency,
    String office,String hvd,boolean territorial,List<Column> columns,Person person,
    Set<Acceptance> accepted,Map<UUID,Choice> rows) {
  record Key(String node,String iri) {}
  record Column(Key key,String header) {}
  record Person(String answer,String reason,List<Criterion> rowCriteria) {}
  record Criterion(Key key,Set<String> out,Set<String> known) {}
  record Acceptance(Key key,Signal signal) {}
  record Choice(String valueHash,boolean publish) {}

  static OpenDataRule read(byte[] bytes,OpenDataConfig config){
    config.requireEnabled();
    require(bytes!=null && bytes.length<=262144);
    JsonNode root;
    try{root=LotContract.decode(bytes);}
    catch(IllegalArgumentException invalid){throw invalidRule();}
    fields(root,"name","title","description","theme","frequency","office","hvd","territorial",
        "columns","person","accepted","rows");
    String name=text(root,"name",80);
    require(name.matches("[a-z0-9]+(-[a-z0-9]+)*") && !Set.of("catalogo","ente","ufficio").contains(name));
    String office=text(root,"office");
    require(config.offices().containsKey(office));
    String theme=vocabulary(root,"theme",OpenDataConfig.EU+"data-theme/",config);
    String frequency=vocabulary(root,"frequency",OpenDataConfig.EU+"frequency/",config);
    String hvd=root.get("hvd").isNull()?null:vocabulary(root,"hvd",OpenDataConfig.HVD,config);

    var columns=new ArrayList<Column>();
    var headers=new HashSet<>(Set.of("id"));
    var selected=array(root,"columns");
    require(selected.size()>=1 && selected.size()<=1024);
    for(var column:selected){
      fields(column,"node","iri","header");
      String header=text(column,"header",63);
      require(header.matches("[a-z][a-z0-9_]*") && headers.add(header));
      columns.add(new Column(key(column),header));
    }

    var person=root.get("person");
    fields(person,"answer","reason","rowCriteria");
    String answer=text(person,"answer");
    var criteria=new ArrayList<Criterion>();
    for(var criterion:array(person,"rowCriteria")){
      fields(criterion,"node","iri","known","out");
      criteria.add(new Criterion(key(criterion),entries(criterion,"out"),entries(criterion,"known")));
    }
    require("SOME_ROWS".equals(answer) || "THINGS".equals(answer) && criteria.isEmpty());

    var accepted=new HashSet<Acceptance>();
    for(var a:array(root,"accepted")){
      fields(a,"node","iri","signal");
      Signal signal;
      try{signal=Signal.valueOf(text(a,"signal"));}
      catch(IllegalArgumentException unknown){throw invalidRule();}
      if(signal==Signal.TAX_CODE)throw new IllegalArgumentException("TAX_CODE_NOT_ACCEPTABLE");
      accepted.add(new Acceptance(key(a),signal));
    }
    var rows=new HashMap<UUID,Choice>();
    var choices=array(root,"rows");
    require(choices.size()<=1000);
    for(var row:choices){
      fields(row,"id","valueHash","publish");
      String id=text(row,"id"),hash=text(row,"valueHash");
      require(id.matches("[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}") && hash.matches("sha256:[a-f0-9]{64}"));
      require(rows.put(UUID.fromString(id),new Choice(hash,bool(row,"publish")))==null);
    }
    return new OpenDataRule(name,text(root,"title",200),text(root,"description",4000),theme,frequency,
        office,hvd,bool(root,"territorial"),List.copyOf(columns),
        new Person(answer,text(person,"reason",1000),List.copyOf(criteria)),Set.copyOf(accepted),Map.copyOf(rows));
  }

  private static String vocabulary(JsonNode rule,String field,String prefix,OpenDataConfig config){
    String iri=text(rule,field);
    require(iri.startsWith(prefix));
    config.label(iri);
    return iri;
  }

  private static Set<String> entries(JsonNode criterion,String field){
    var values=new HashSet<String>();
    for(var value:array(criterion,field)){
      require(value.isTextual() && iri(value.textValue()));
      values.add(value.textValue());
    }
    return Set.copyOf(values);
  }

  static boolean iri(String value){
    return CanonicalValueType.absolute(value) && value.codePoints().noneMatch(Character::isISOControl);
  }

  private static Key key(JsonNode object){
    String node=text(object,"node"),iri=text(object,"iri");
    require(node.matches("[A-Za-z][A-Za-z0-9_.-]{0,95}") && iri(iri));
    return new Key(node,iri);
  }

  private static void fields(JsonNode node,String... names){
    require(node.isObject() && node.size()==names.length);
    for(String name:names)require(node.has(name));
  }

  private static JsonNode array(JsonNode parent,String name){
    require(parent.path(name).isArray());
    return parent.get(name);
  }

  private static boolean bool(JsonNode parent,String name){
    require(parent.path(name).isBoolean());
    return parent.get(name).booleanValue();
  }

  private static String text(JsonNode parent,String name){return text(parent,name,262144);}
  private static String text(JsonNode parent,String name,int max){
    String value=parent.path(name).textValue();
    require(OpenDataConfig.plain(value) && value.codePointCount(0,value.length())<=max);
    return value;
  }

  static void require(boolean valid){if(!valid)throw invalidRule();}
  private static IllegalArgumentException invalidRule(){return new IllegalArgumentException("INVALID_OPEN_DATA_RULE");}
}
