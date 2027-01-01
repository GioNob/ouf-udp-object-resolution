package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.JSON;
import java.io.*;
import java.util.*;

/** One row or the catalog. Absolute IRIs only, expanded JSON-LD, Turtle's N-Triples subset. */
final class OpenDataRdf {
  static final String RDF="http://www.w3.org/1999/02/22-rdf-syntax-ns#";
  static final String TYPE=RDF+"type";
  static final String MU="https://w3id.org/italia/onto/MU/";
  private record Term(String value,String datatype,String language,boolean resource) {}
  private final Map<String,Map<String,Set<Term>>> subjects=new LinkedHashMap<>();

  private void add(String s,String p,Term term){
    subjects.computeIfAbsent(s,k->new LinkedHashMap<>())
        .computeIfAbsent(p,k->new LinkedHashSet<>()).add(term);
  }
  void type(String s,String... types){for(String type:types)link(s,TYPE,type);}
  void link(String s,String p,String iri){add(s,p,new Term(iri,null,null,true));}
  void literal(String s,String p,String value,String datatype){add(s,p,new Term(value,datatype,null,false));}
  void italian(String s,String p,String value){add(s,p,new Term(value,null,"it",false));}

  /** One description per selected property, shared by distributions and the catalogue. */
  void properties(OpenDataRule rule,String dataset){
    for(var column:rule.columns()){
      var term=column.term();
      if(term==null)continue;
      String property=column.key().iri();
      if(dataset!=null)link(dataset,OpenDataCatalog.DCT+"relation",property);
      type(property,RDF+"Property");
      italian(property,OpenDataCatalog.RDFS+"label",term.label());
      if(term.vocabularyRef()!=null){
        link(property,OpenDataCatalog.DCT+"relation",term.vocabularyRef());
        type(term.vocabularyRef(),OpenDataCatalog.SKOS+"ConceptScheme");
      }else{
        link(property,OpenDataCatalog.RDFS+"range",term.datatype());
        var unit=term.unit();
        if(unit.iri()==null)italian(property,OpenDataCatalog.RDFS+"comment","Unità di misura in "+unit.label());
        else{
          link(property,MU+"hasMeasurementUnit",unit.iri());
          type(unit.iri(),MU+"MeasurementUnit");
          literal(unit.iri(),OpenDataCatalog.RDFS+"label",unit.label(),null);
        }
      }
    }
  }

  private static String quote(String text) throws IOException {
    return JSON.writeValueAsString(text);
  }

  void write(Writer turtle,Writer json,boolean comma) throws IOException {
    for(var subject:subjects.entrySet()){
      String s=subject.getKey();
      if(comma)json.write(',');
      comma=true;
      json.write("{\"@id\":"+quote(s));
      for(var property:subject.getValue().entrySet()){
        String p=property.getKey();
        json.write(","+quote(TYPE.equals(p)?"@type":p)+":[");
        boolean first=true;
        for(var term:property.getValue()){
          if(!first)json.write(',');
          first=false;
          String value=quote(term.value);
          turtle.write("<"+s+"> <"+p+"> ");
          if(term.resource){
            turtle.write("<"+term.value+">");
            json.write(TYPE.equals(p)?value:"{\"@id\":"+value+"}");
          }else{
            turtle.write(value);
            json.write("{\"@value\":"+value);
            if(term.datatype!=null){
              turtle.write("^^<"+term.datatype+">");
              json.write(",\"@type\":"+quote(term.datatype));
            }
            if(term.language!=null){
              turtle.write("@"+term.language);
              json.write(",\"@language\":"+quote(term.language));
            }
            json.write('}');
          }
          turtle.write(" .\n");
        }
        json.write(']');
      }
      json.write('}');
    }
  }

  static String escape(String text){
    return text.replace("&","&amp;").replace("<","&lt;").replace(">","&gt;")
        .replace("\"","&quot;").replace("'","&#39;").replace("\r","&#13;");
  }

  /** Predicates come exclusively from the closed catalog vocabulary. */
  String xml(Map<String,String> prefixes){
    var xml=new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<rdf:RDF");
    new TreeMap<>(prefixes).forEach((ns,prefix)->xml.append(" xmlns:").append(prefix).append("=\"")
        .append(escape(ns)).append('"'));
    xml.append(">\n");
    subjects.forEach((s,properties)->{
      xml.append("<rdf:Description rdf:about=\"").append(escape(s)).append("\">\n");
      properties.forEach((p,terms)->{
        int split=Math.max(p.lastIndexOf('#'),p.lastIndexOf('/'))+1;
        String name=Objects.requireNonNull(prefixes.get(p.substring(0,split)))+":"+p.substring(split);
        for(var term:terms){
          xml.append('<').append(name);
          if(term.resource)xml.append(" rdf:resource=\"").append(escape(term.value)).append("\"/>");
          else{
            if(term.language!=null)xml.append(" xml:lang=\"").append(term.language).append('"');
            if(term.datatype!=null)xml.append(" rdf:datatype=\"").append(escape(term.datatype)).append('"');
            xml.append('>').append(escape(term.value)).append("</").append(name).append('>');
          }
          xml.append('\n');
        }
      });
      xml.append("</rdf:Description>\n");
    });
    return xml.append("</rdf:RDF>\n").toString();
  }
}
