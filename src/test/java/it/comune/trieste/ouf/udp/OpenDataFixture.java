package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.JSON;
import static it.comune.trieste.ouf.udp.OpenDataRule.*;
import static it.comune.trieste.ouf.udp.OpenDataTable.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.core.io.ClassPathResource;

class OpenDataFixture {
  static final String NS="https://vocab.example/", BASE="https://data.example/open", CATEGORY="c_164e0bf5";
  static final Key TEXT=key("text"), PRIVATE=key("private"), EXTRA=key("extra"), CODE=key("code"),
      NUMBER=key("number"), DATE=key("date"), POSITION=key("position"), LINK=new Key("other",NS+"label");
  static final String TAX="RSSMRA80A01H501U";
  static final OpenDataConfig CONFIG=config(Map.of());
  static final Field STRING=new Field("string",true,null);
  static final Map<String,Entry> ENTRIES=Map.of(NS+"a",new Entry("Attiva",null),
      NS+"b",new Entry("Cessata",java.time.LocalDate.of(2025,1,1)),NS+"c",new Entry("Nuova",null));
  static final Field CONTROLLED=new Field("concept",true,ENTRIES::get);

  static OpenDataConfig config(Map<String,String> overrides){
    var yaml=new YamlPropertiesFactoryBean();
    yaml.setResources(new ClassPathResource("application.yml"));
    var source=new MapConfigurationPropertySource();
    String prefix="ouf.udp.open-data.";
    yaml.getObject().forEach((k,v)->{
      if(k.toString().startsWith(prefix))source.put(k.toString(),v);
    });
    source.put(prefix+"enabled",true);
    source.put(prefix+"public-base-url",BASE);
    source.put(prefix+"organization","Organizzazione <&>");
    source.put(prefix+"ipa","test");
    source.put(prefix+"offices.unit.name","Unità & prova");
    source.put(prefix+"offices.unit.email","unit@example.invalid");
    source.put(prefix+"hvd-categories.["+CATEGORY+"]","Mobilità");
    overrides.forEach((k,v)->source.put(prefix+k,v));
    return new Binder(source).bind("ouf.udp.open-data",OpenDataConfig.class).get();
  }
  static Key key(String name){return new Key("record",NS+name);}
  static UUID id(long n){return new UUID(0,n);}
  static Cell text(String v){return Cell.scalar("IDENTITY",v);}
  static final String RELATION=NS+"relation", KIND=NS+"Kind";
  static Cell text(String v,UUID object){return new Cell(v,text(v).read(),object);}
  static Link link(UUID from,UUID to){return link(LotOverview.START,from,LINK.node(),false,to);}
  static Link link(LotOverview.Position at,UUID from,String node,boolean inverse,UUID to){
    return new Link(at,from,new LotOverview.Step(node,1,"KIND",RELATION,inverse,true),to,KIND,false);
  }
  static Row row(UUID id,Map<Key,List<Cell>> values,Link... links){return new Row(id,values,Map.of(),List.of(links));}
  static List<Cell> one(String v){return List.of(text(v));}
  static ObjectNode draft(Key... keys){
    var rule=JSON.createObjectNode().put("name","items").put("title","Titolo").put("description","Descrizione")
        .put("theme",OpenDataConfig.EU+"data-theme/ECON").put("frequency",OpenDataConfig.EU+"frequency/IRREG")
        .put("office","unit").putNull("hvd").put("territorial",false);
    rule.putObject("person").put("answer","THINGS").put("reason","Cose").putArray("rowCriteria");
    rule.putArray("accepted");
    rule.putArray("rows");
    var columns=rule.putArray("columns");
    for(var key:keys)columns.addObject().put("node",key.node()).put("iri",key.iri())
        .put("header",key.iri().substring(NS.length()));
    return rule;
  }
  static OpenDataRule rule(ObjectNode json){
    return OpenDataRule.read(json.toString().getBytes(StandardCharsets.UTF_8),CONFIG);
  }
  static void accept(ObjectNode json,Key key,String signal){
    json.withArray("accepted").addObject().put("node",key.node()).put("iri",key.iri()).put("signal",signal);
  }
  static OpenDataTable table(Map<Key,Field> fields){return new OpenDataTable(NS+"Item",fields);}
}
