package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.OpenDataRule.*;
import static it.comune.trieste.ouf.udp.OpenDataTable.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

final class OpenDataFiles {
  enum Format { csv, jsonld, ttl }
  record FileInfo(Format format,long bytes) {}
  record Count(String node,String iri,long rows) {}
  record SignalCount(String node,String iri,boolean open,OpenDataSignals.Signal signal,long rows) {}
  record Report(long rows,long notIncluded,long toDecide,List<FileInfo> files,List<SignalCount> signals,
                List<Count> unique,List<Count> unread,String contentHash) {}

  private final OpenDataTable table;
  private final OpenDataRule rule;
  final OpenDataSelection selection;
  OpenDataProjection projection;
  /** Told of every row that is read, in order. */
  java.util.function.BiConsumer<UUID,OpenDataSelection.Result> seen=(id,result)->{};
  private final String base;
  private final String stem;
  private final Map<String,Integer> places=new HashMap<>();

  OpenDataFiles(OpenDataConfig config,OpenDataRule rule,OpenDataTable table){
    this(config,rule,table,rule.name());
  }

  OpenDataFiles(OpenDataConfig config,OpenDataRule rule,OpenDataTable table,String stableSlug){
    this.table=table;
    this.rule=rule;
    this.selection=new OpenDataSelection(rule,table,config,stableSlug);
    this.base=config.publicBaseUrl()+"/"+rule.name()+"#";
    this.stem=config.fileStem();
    for(var column:rule.columns())places.putIfAbsent(column.key().iri(),places.size()+1);
  }

  private static final class Sink extends OutputStream {
    final OutputStream target;
    final MessageDigest sha;
    final Writer writer;
    long bytes;
    Sink(OutputStream target){
      this.target=Objects.requireNonNull(target);
      try{sha=MessageDigest.getInstance("SHA-256");}
      catch(NoSuchAlgorithmException unavailable){throw new IllegalStateException(unavailable);}
      writer=new BufferedWriter(new OutputStreamWriter(this,StandardCharsets.UTF_8));
    }
    @Override public void write(int b) throws IOException {
      target.write(b);
      sha.update((byte)b);
      bytes++;
    }
    @Override public void write(byte[] b,int off,int len) throws IOException {
      target.write(b,off,len);
      sha.update(b,off,len);
      bytes+=len;
    }
    String finish() throws IOException {
      writer.flush();
      target.flush();
      return "sha256:"+HexFormat.of().formatHex(sha.digest());
    }
  }

  /** As in LotServing.roots, the pinned source must seek by unsigned UUID. Fail on gaps in
   * the expected count or on reordering. The caller owns all streams and discards incomplete output. */
  Report write(Iterable<Row> ordered,long represented,long quarantined,Map<Format,OutputStream> outputs)
      throws IOException {
    try{return calculate(ordered,represented,quarantined,outputs);}
    catch(IOException | UncheckedIOException unavailable){
      throw new IOException("UDP_OPEN_DATA_IO_UNAVAILABLE");
    }
  }

  private Report calculate(Iterable<Row> ordered,long represented,long quarantined,Map<Format,OutputStream> outputs)
      throws IOException {
    require(represented>=0 && quarantined>=0);
    var sinks=new EnumMap<Format,Sink>(Format.class);
    for(var format:Format.values())sinks.put(format,new Sink(outputs.get(format)));
    var csv=sinks.get(Format.csv).writer;
    var json=sinks.get(Format.jsonld).writer;
    var ttl=sinks.get(Format.ttl).writer;
    csv(csv,selection.headers);
    json.write('[');
    boolean described=rule.hasTerms();
    if(described){
      var properties=new OpenDataRdf();
      properties.properties(rule,null);
      properties.write(ttl,json,false);
    }
    var signals=new TreeMap<Acceptance,Long>(Comparator.comparing((Acceptance a)->a.key().node())
        .thenComparing(a->a.key().iri()).thenComparing(Acceptance::signal));
    var unread=new HashMap<Key,Long>();
    long read=0,published=0,held=0;
    String last="";
    long[] single;
    try(var unique=new OpenDataUnique(rule.columns().size());var objects=new OpenDataObjects()){
      for(var row:ordered){
        String id=row.id().toString();
        if(id.compareTo(last)<=0 || ++read>represented)throw new IllegalArgumentException("INVALID_ROW_ORDER");
        last=id;
        var result=selection.select(row);
        seen.accept(row.id(),result);
        for(var a:result.signals())signals.merge(a,1L,Long::sum);
        if(result.part()==OpenDataSelection.Part.HELD)held++;
        if(result.part()!=OpenDataSelection.Part.FILE)continue;
        for(var key:result.unread())unread.merge(key,1L,Long::sum);
        var line=line(id,result,rule,table);
        var graph=new OpenDataRdf();
        String subject=base+id;
        graph.type(subject,table.classIri());
        int index=0;
        for(var column:rule.columns()){
          var key=column.key();
          var values=result.values().getOrDefault(key,List.of());
          if("record".equals(key.node()))for(var v:values){
            if(v.uri().isEmpty())graph.literal(subject,key.iri(),v.text(),table.fields().get(key).datatype());
            else graph.link(subject,key.iri(),v.uri());
          }
          unique.add(index++,values.stream().map(Value::identity).toList());
        }
        linked(row,result,graph,objects);
        if(selection.objectPrefix!=null){
          var cells=selection.distribution(row.id(),result,line.subList(1,line.size()));
          cells.addFirst(id);
          line=cells;
          if(projection!=null)projection.add(row,result,line);
        }
        csv(csv,line);
        graph.write(ttl,json,described || published>0);
        published++;
      }
      if(read!=represented)throw new IllegalStateException("UDP_INCOMPLETE_READ");
      single=unique.finish();
      objects.write(base,ttl,json,described || published>0);
    }
    json.write("]\n");
    var files=new ArrayList<FileInfo>();
    var hashes=new TreeMap<String,String>();
    for(var format:Format.values()){
      var sink=sinks.get(format);
      hashes.put(stem+"."+format,sink.finish());
      files.add(new FileInfo(format,sink.bytes));
    }
    var counts=new ArrayList<SignalCount>();
    signals.forEach((a,n)->counts.add(new SignalCount(a.key().node(),a.key().iri(),
        table.fields().get(a.key()).open(),a.signal(),n)));
    var uniqueCounts=new LinkedHashMap<Key,Count>();
    var missingCounts=new LinkedHashMap<Key,Count>();
    for(int i=0;i<rule.columns().size();i++){
      var key=rule.columns().get(i).key();
      uniqueCounts.put(key,new Count(key.node(),key.iri(),single[i]));
      if(unread.containsKey(key))missingCounts.put(key,new Count(key.node(),key.iri(),unread.get(key)));
    }
    return new Report(published,read-published+quarantined,held,List.copyOf(files),List.copyOf(counts),
        List.copyOf(uniqueCounts.values()),List.copyOf(missingCounts.values()),LotContract.hash(hashes));
  }

  /** Every value on its own object, and the approved links that lead from the row to it. */
  private void linked(Row row,OpenDataSelection.Result result,OpenDataRdf graph,OpenDataObjects objects) throws IOException {
    if(result.linked().isEmpty())return;
    var rows=new HashSet<UUID>();
    for(var link:row.links())if(link.row())rows.add(link.to());
    var needed=new HashSet<End>();
    for(var item:result.linked()){
      var key=item.key();
      needed.add(new End(new LotOverview.Position(key.node(),0),item.object()));
      // Another row of the file says this by itself.
      if(rows.contains(item.object()) && selection.chosen.contains(new Key("record",key.iri())))continue;
      boolean text=item.value().uri().isEmpty();
      objects.add(item.object(),places.get(key.iri()),key.iri(),text?item.value().text():item.value().uri(),
          text?table.fields().get(key).datatype():null);
    }
    // The reading gives no order to the links.
    var own=new TreeSet<List<String>>(Comparator.comparing(triple->String.join(" ",triple)));
    for(var link:row.links().reversed()){
      if(!needed.contains(link.end()))continue;
      needed.add(link.start());
      if(!link.row())objects.add(link.to(),0,OpenDataRdf.TYPE,link.classIri(),null);
      var from=link.step().inverse()?link.to():link.from();
      var to=link.step().inverse()?link.from():link.to();
      if(row.id().equals(link.from()))own.add(List.of(base+from,link.step().iri(),base+to));
      else objects.add(from,places.size()+1,link.step().iri(),base+to,null);
    }
    own.forEach(triple->graph.link(triple.get(0),triple.get(1),triple.get(2)));
  }

  static List<String> line(String id,OpenDataSelection.Result result,OpenDataRule rule,OpenDataTable table){
    var line=new ArrayList<String>();
    line.add(id);
    for(var column:rule.columns()){
      var texts=new StringJoiner("|");
      var uris=new StringJoiner("|");
      var dates=new StringJoiner("|");
      for(var value:result.values().getOrDefault(column.key(),List.of())){
        texts.add(value.text());
        uris.add(value.uri());
        dates.add(value.until());
      }
      line.add(texts.toString());
      if(table.fields().get(column.key()).controlled()){
        line.add(uris.toString());
        line.add(dates.toString());
      }
    }
    return line;
  }

  private static void csv(Writer out,List<String> fields) throws IOException {
    boolean first=true;
    for(String field:fields){
      if(!first)out.write(',');
      first=false;
      if(field.indexOf(',')>=0 || field.indexOf('"')>=0 || field.indexOf('\n')>=0 || field.indexOf('\r')>=0){
        out.write('"');
        out.write(field.replace("\"","\"\""));
        out.write('"');
      }else out.write(field);
    }
    out.write("\r\n");
  }
}
