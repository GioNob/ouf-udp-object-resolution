package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.OpenDataSignals.Signal;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** Closed rule. Only the enclosing event owns the revision and the namespace of table names. */
record OpenDataRule(String name,String title,String description,String theme,String frequency,
    String office,String hvd,boolean territorial,List<Column> columns,Person person,
    Set<Acceptance> accepted,Map<UUID,Choice> rows) {
  record Key(String node,String iri) {}
  record Unit(String label,String iri) {}
  // La regola firmata da Onboarding attesta la revisione semantica che UDP non può verificare autonomamente.
  record Term(String revisionId,String semanticVersion,String publicationSetId,String label,
      String datatype,Unit unit,String vocabularyRef) {}
  record Column(Key key,String header,Term term) {}
  boolean hasTerms(){return columns.stream().anyMatch(c->c.term()!=null);}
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
    require(slug(name));
    String office=text(root,"office");
    require(config.offices().containsKey(office));
    String theme=vocabulary(root,"theme",OpenDataConfig.EU+"data-theme/",config);
    String frequency=vocabulary(root,"frequency",OpenDataConfig.EU+"frequency/",config);
    String hvd=root.get("hvd").isNull()?null:vocabulary(root,"hvd",OpenDataConfig.HVD,config);

    var columns=new ArrayList<Column>();
    var properties=new HashMap<String,Term>();
    var revisions=new HashMap<String,String>();
    var headers=new HashSet<>(Set.of("id"));
    var selected=array(root,"columns");
    require(selected.size()>=1 && selected.size()<=1024);
    for(var column:selected){
      if(column.has("term"))fields(column,"node","iri","header","term");
      else fields(column,"node","iri","header");
      String header=text(column,"header",63);
      require(header.matches("[a-z][a-z0-9_]*") && headers.add(header));
      var key=key(column);
      var term=column.has("term")?term(column.get("term")):null;
      if(term!=null){
        require(term.equals(properties.computeIfAbsent(key.iri(),k->term)));
        require(key.iri().equals(revisions.computeIfAbsent(term.revisionId(),k->key.iri())));
      }
      columns.add(new Column(key,header,term));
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

  static boolean slug(String name){
    return name!=null && name.length()<=80 && name.matches("[a-z0-9]+(-[a-z0-9]+)*")
        && !Set.of("catalogo","ente","ufficio").contains(name);
  }

  private static String uuid(JsonNode node,String name){
    String value=text(node,name,36);
    require(value.matches("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"));
    return value;
  }

  private static Term term(JsonNode node){
    String revision=uuid(node,"revisionId"),publication=uuid(node,"publicationSetId");
    String version=text(node,"semanticVersion",4096);
    require(version.matches("(?:0|[1-9][0-9]*)\\.(?:0|[1-9][0-9]*)\\.(?:0|[1-9][0-9]*)"));
    // The published Italian name of the property, attested by the approved rule.
    String name=text(node,"label",200);
    require(!name.isBlank() && name.codePoints().noneMatch(Character::isISOControl));
    if(node.has("vocabularyRef")){
      fields(node,"revisionId","semanticVersion","publicationSetId","label","vocabularyRef");
      String ref=text(node,"vocabularyRef");
      require(iri(ref));
      return new Term(revision,version,publication,name,null,null,ref);
    }
    fields(node,"revisionId","semanticVersion","publicationSetId","label","datatype","unit");
    String datatype=text(node,"datatype");
    require(datatype.equals(CanonicalValueType.XSD+"integer") || datatype.equals(CanonicalValueType.XSD+"decimal"));
    var unit=node.get("unit");
    if(unit.has("iri"))fields(unit,"label","iri");
    else fields(unit,"label");
    String label=text(unit,"label");
    require(label.codePoints().noneMatch(Character::isISOControl));
    String ref=unit.has("iri")?text(unit,"iri"):null;
    require(ref==null || iri(ref));
    return new Term(revision,version,publication,name,datatype,new Unit(label,ref),null);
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
