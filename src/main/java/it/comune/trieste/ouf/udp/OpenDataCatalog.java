package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.OpenDataRule.require;
import static it.comune.trieste.ouf.udp.OpenDataRdf.*;
import static it.comune.trieste.ouf.udp.OpenDataFiles.*;
import static it.comune.trieste.ouf.udp.CanonicalValueType.XSD;
import java.io.*;
import java.time.LocalDate;
import java.util.*;

final class OpenDataCatalog {
  static final String IT="http://dati.gov.it/onto/dcatapit#", DCAT="http://www.w3.org/ns/dcat#",
      AP="http://data.europa.eu/r5r/", DCT="http://purl.org/dc/terms/", FOAF="http://xmlns.com/foaf/0.1/",
      SKOS="http://www.w3.org/2004/02/skos/core#", VCARD="http://www.w3.org/2006/vcard/ns#",
      RDFS="http://www.w3.org/2000/01/rdf-schema#";
  private static final String LAW="http://data.europa.eu/eli/reg_impl/2023/138/oj";
  private static final String ADMS="http://www.w3.org/ns/adms#";
  private static final Map<String,String> PREFIXES=Map.of(RDF,"rdf",DCAT,"dcat",AP,"dcatap",
      DCT,"dct",FOAF,"foaf",SKOS,"skos",VCARD,"vcard");

  record Table(OpenDataRule rule,LocalDate issued,LocalDate modified,Report report,
               Map<OpenDataRule.Key,OpenDataTable.Definition> layout) {
    Table(OpenDataRule rule,LocalDate issued,LocalDate modified,Report report){
      this(rule,issued,modified,report,Map.of());
    }
    Table {
      require(!modified.isBefore(issued));
      if(report!=null){
        var missing=EnumSet.allOf(Format.class);
        for(var file:report.files())require(file.bytes()>=0 && missing.remove(file.format()));
        require(missing.isEmpty());
      }
    }
    boolean removed(){return report==null;}
  }
  record Documents(String turtle,String xml,String jsonLd) {}

  private final OpenDataConfig config;
  private final String base,agent,catalog;

  OpenDataCatalog(OpenDataConfig config){
    config.requireEnabled();
    this.config=config;
    base=config.publicBaseUrl();
    agent=base+"/ente";
    catalog=base+"/catalogo";
  }

  private static Collection<Table> ordered(Collection<Table> tables){
    var sorted=new TreeMap<String,Table>();
    for(var t:tables)require(sorted.put(t.rule.name(),t)==null);
    return sorted.values();
  }

  Documents render(Collection<Table> tables,LocalDate created) throws IOException {
    var g=new OpenDataRdf();
    g.type(agent,IT+"Agent",FOAF+"Agent");
    g.literal(agent,DCT+"identifier",config.ipa(),null);
    g.italian(agent,FOAF+"name",config.organization());
    g.type(catalog,IT+"Catalog",DCAT+"Catalog");
    g.italian(catalog,DCT+"title",config.title());
    g.italian(catalog,DCT+"description",config.description());
    g.link(catalog,DCT+"publisher",agent);
    g.type(base+"/",FOAF+"Document");
    g.link(catalog,FOAF+"homepage",base+"/");
    g.type(config.language(),DCT+"LinguisticSystem");
    g.link(catalog,DCT+"language",config.language());
    date(g,catalog,"issued",created);
    LocalDate modified=created;
    var prefixes=new HashMap<>(PREFIXES);
    for(var t:ordered(tables)){
      if(t.rule.territorial() && !config.catalogTerritorial())continue;
      if(t.removed())prefixes.put(ADMS,"adms");
      else if(t.rule.hasTerms()){
        prefixes.put(RDFS,"rdfs");
        prefixes.put(MU,"mu");
      }
      if(t.modified.isAfter(modified))modified=t.modified;
      dataset(g,t);
    }
    date(g,catalog,"modified",modified);
    var ttl=new StringWriter();
    var json=new StringWriter();
    json.write('[');
    g.write(ttl,json,false);
    json.write("]\n");
    return new Documents(ttl.toString(),g.xml(prefixes),json.toString());
  }

  private static void date(OpenDataRdf g,String subject,String property,LocalDate date){
    g.literal(subject,DCT+property,date.toString(),XSD+"date");
  }

  private void describe(OpenDataRdf g,String iri,String type){
    g.type(iri,type);
    g.italian(iri,SKOS+"prefLabel",config.label(iri));
  }

  private void dataset(OpenDataRdf g,Table t){
    var r=t.rule;
    String page=base+"/"+r.name(),dataset=page+"#dataset";
    g.type(page,FOAF+"Document",RDFS+"Resource");
    g.link(catalog,DCAT+"dataset",dataset);
    g.type(dataset,IT+"Dataset",DCAT+"Dataset");
    g.literal(dataset,DCT+"identifier",config.ipa()+":"+r.name(),null);
    g.italian(dataset,DCT+"title",r.title());
    String description=r.description();
    if(!t.removed() && r.hasTerms()){
      g.properties(r,dataset);
      var details=new StringBuilder(description).append("\n\nCampi del file");
      if(config.objectUrlEnabled())details.append("\nobject_url — Indirizzo pubblico stabile della riga");
      for(var c:r.columns()){
        details.append("\n").append(c.header()).append(" — ")
            .append(c.term()==null?"":c.term().label()+" — ").append(type(t,c));
        if(c.term()!=null){
          if(c.term().unit()!=null)details.append(" in ").append(c.term().unit().label());
          else details.append(" — ").append(c.term().vocabularyRef());
        }
      }
      description=details.toString();
    }
    g.italian(dataset,DCT+"description",description);
    date(g,dataset,"issued",t.issued);
    date(g,dataset,"modified",t.modified);
    describe(g,r.theme(),SKOS+"Concept");
    describe(g,r.frequency(),DCT+"Frequency");
    g.link(dataset,DCAT+"theme",r.theme());
    g.link(dataset,DCT+"accrualPeriodicity",r.frequency());
    g.link(dataset,DCT+"rightsHolder",agent);
    g.link(dataset,DCT+"publisher",agent);
    g.link(dataset,DCT+"language",config.language());
    g.link(dataset,DCAT+"landingPage",page);
    String contact=base+"/ufficio/"+r.office();
    var office=config.offices().get(r.office());
    if(office==null)throw new IllegalStateException("UDP_OFFICE_UNAVAILABLE");
    g.type(contact,IT+"Organization",VCARD+"Organization",VCARD+"Kind");
    g.literal(contact,VCARD+"fn",office.name(),XSD+"string");
    g.type("mailto:"+office.email(),VCARD+"Email",RDFS+"Resource");
    g.link(contact,VCARD+"hasEmail","mailto:"+office.email());
    g.link(dataset,DCAT+"contactPoint",contact);
    if(r.hvd()!=null){
      g.type(LAW,"http://data.europa.eu/eli/ontology#LegalResource");
      g.link(dataset,AP+"applicableLegislation",LAW);
      describe(g,r.hvd(),SKOS+"Concept");
      g.link(dataset,AP+"hvdCategory",r.hvd());
    }
    if(t.removed()){
      String withdrawn=OpenDataConfig.EU+"dataset-status/WITHDRAWN";
      g.type(withdrawn,SKOS+"Concept");
      g.italian(withdrawn,SKOS+"prefLabel","ritirato");
      g.link(dataset,ADMS+"status",withdrawn);
      return;
    }
    var license=config.license();
    g.type(license.uri(),IT+"LicenseDocument",DCT+"LicenseDocument");
    g.type(license.type(),SKOS+"Concept");
    g.italian(license.type(),SKOS+"prefLabel",license.typeLabel());
    g.link(license.uri(),DCT+"type",license.type());
    g.italian(license.uri(),FOAF+"name",license.name());
    for(var file:t.report.files().stream().sorted(Comparator.comparing(FileInfo::format)).toList()){
      String distribution=page+"#"+file.format();
      g.link(dataset,DCAT+"distribution",distribution);
      g.type(distribution,IT+"Distribution",DCAT+"Distribution");
      String format=OpenDataConfig.EU+"file-type/"+switch(file.format()){
        case csv -> "CSV";
        case jsonld -> "JSON_LD";
        case ttl -> "RDF_TURTLE";
      };
      g.type(format,DCT+"MediaTypeOrExtent");
      g.link(distribution,DCT+"format",format);
      g.link(distribution,DCT+"license",license.uri());
      g.link(distribution,DCAT+"accessURL",page);
      g.link(distribution,DCAT+"downloadURL",download(page,file));
      g.literal(distribution,DCAT+"byteSize",Long.toString(file.bytes()),XSD+"nonNegativeInteger");
      date(g,distribution,"modified",t.modified);
      if(r.hvd()!=null)g.link(distribution,AP+"applicableLegislation",LAW);
    }
  }

  private String download(String page,FileInfo file){return page+"/"+config.fileStem()+"."+file.format();}

  private static String start(String title){
    return "<!doctype html><html lang=\"it\"><head><meta charset=\"utf-8\"><title>"+escape(title)
        +"</title></head><body><h1>"+escape(title)+"</h1>";
  }

  String index(Collection<Table> tables){
    var html=new StringBuilder(start(config.title())).append("<p>").append(escape(config.description())).append("</p>");
    for(var t:ordered(tables))section(html,t,true);
    return html.append("</body></html>").toString();
  }

  String page(Table table){
    var html=new StringBuilder(start(table.rule.title()));
    section(html,table,false);
    return html.append("</body></html>").toString();
  }

  private static String type(Table table,OpenDataRule.Column c){
    var term=c.term();
    var field=table.layout.get(c.key());
    String type=term!=null ? (term.unit()==null?"concept":CanonicalValueType.BASE.get(term.datatype()))
        : field==null?"":field.type();
    return switch(type){
      case "integer" -> "Numero intero";
      case "decimal" -> "Numero decimale";
      case "concept" -> "Voce di un elenco";
      case "string" -> "Testo";
      case "date" -> "Data";
      case "datetime" -> "Data e ora";
      case "geometry" -> "Posizione";
      case "boolean" -> "Sì o no";
      default -> "Non indicato";
    };
  }

  private static String reference(String iri,String label,String fallback){
    var uri=java.net.URI.create(iri);
    if(uri.getHost()==null || uri.getRawUserInfo()!=null || !Set.of("http","https").contains(uri.getScheme()))
      return escape(fallback);
    return "<a href=\""+escape(iri)+"\">"+escape(label)+"</a>";
  }

  private void fields(StringBuilder html,Table table){
    html.append("<table><caption>Campi del file</caption><thead><tr>");
    for(String title:List.of("Nome","Significato","Tipo","Unità","Elenco"))
      html.append("<th scope=\"col\">").append(title).append("</th>");
    html.append("</tr></thead><tbody><tr><th scope=\"row\">id</th><td>Identificativo della riga</td>")
        .append("<td>Testo</td><td>—</td><td>—</td></tr>");
    if(config.objectUrlEnabled())html.append("<tr><th scope=\"row\">object_url</th><td>Indirizzo pubblico stabile della riga</td><td>URL</td><td>—</td><td>—</td></tr>");
    for(var c:table.rule.columns()){
      var term=c.term();
      String name=c.header().replace('_',' ');
      String meaning=term!=null?term.label():Character.toUpperCase(name.charAt(0))+name.substring(1);
      String unit="—",list="—";
      if(term!=null && term.unit()!=null){
        var u=term.unit();
        unit=u.iri()==null?escape(u.label()):reference(u.iri(),u.label(),u.label());
      }
      if(term!=null && term.vocabularyRef()!=null){
        String ref=term.vocabularyRef();
        list=reference(ref,"Elenco per "+name,ref);
      }
      html.append("<tr><th scope=\"row\">").append(escape(c.header())).append("</th><td>")
          .append(reference(c.key().iri(),meaning,meaning));
      unread(html,table.report,c);
      html.append("</td><td>").append(type(table,c)).append("</td><td>").append(unit)
          .append("</td><td>").append(list).append("</td></tr>");
      var field=table.layout.get(c.key());
      if(term!=null && term.vocabularyRef()!=null || field!=null && field.type().equals("concept")){
        html.append("<tr><th scope=\"row\">").append(escape(c.header())).append("_uri</th><td>Riferimento alla voce di ")
            .append(escape(name)).append("</td><td>Testo</td><td>—</td><td>—</td></tr>")
            .append("<tr><th scope=\"row\">").append(escape(c.header())).append("_fino_al</th><td>Ultimo giorno di validità della voce di ")
            .append(escape(name)).append("</td><td>Data</td><td>—</td><td>—</td></tr>");
      }
    }
    html.append("</tbody></table><p>Le definizioni sono quelle approvate per questa edizione. ")
        .append("Quando riceviamo una modifica o un ritiro, sospendiamo i file interessati fino a una nuova approvazione.</p>");
  }

  private static void unread(StringBuilder html,Report report,OpenDataRule.Column c){
    for(var count:report.unread())if(count.node().equals(c.key().node()) && count.iri().equals(c.key().iri()))
      html.append(" (").append(count.rows()).append(count.rows()==1?" cella non riconosciuta)":" celle non riconosciute)");
  }

  private void section(StringBuilder html,Table table,boolean index){
    var r=table.rule;
    String page=base+"/"+r.name();
    html.append("<section>");
    if(index)html.append("<h2><a href=\"").append(escape(page)).append("\">").append(escape(r.title())).append("</a></h2>");
    html.append("<p>").append(escape(r.description())).append("</p><p>")
        .append(table.removed()?"Non più pubblica dal ":"Aggiornata il ").append(table.modified).append("</p>");
    if(table.removed() && r.hasTerms())
      html.append("<p>I file di questa edizione non sono più disponibili. Per pubblicarli di nuovo occorre una nuova approvazione.</p>");
    if(!table.removed()){
      var report=table.report;
      html.append("<p>").append(report.rows()).append(" righe, ").append(report.notIncluded())
          .append(" righe non incluse</p>");
      if(r.hasTerms())fields(html,table);
      else{
        html.append("<h3>Colonne</h3><ul><li>id</li>");
        if(config.objectUrlEnabled())html.append("<li>object_url</li>");
        for(var c:r.columns()){
          html.append("<li>").append(escape(c.header()));
          unread(html,report,c);
          html.append("</li>");
        }
        html.append("</ul>");
      }
      html.append("<p>Licenza <a href=\"").append(escape(config.license().uri())).append("\">")
          .append(escape(config.license().name())).append("</a></p><ul>");
      for(var file:report.files())html.append("<li><a href=\"").append(escape(download(page,file))).append("\">")
          .append(file.format()).append("</a> (").append(file.bytes()).append(" byte)</li>");
      html.append("</ul><p>Un download già iniziato può terminare anche dopo il ritiro.</p>");
    }
    html.append("</section>");
  }
}
