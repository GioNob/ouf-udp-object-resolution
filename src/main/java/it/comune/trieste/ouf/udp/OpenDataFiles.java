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
  private final OpenDataSelection selection;
  private final String base;
  private final String stem;

  OpenDataFiles(OpenDataConfig config,OpenDataRule rule,OpenDataTable table){
    this.table=table;
    this.rule=rule;
    this.selection=new OpenDataSelection(rule,table,config);
    this.base=config.publicBaseUrl()+"/"+rule.name()+"#";
    this.stem=config.fileStem();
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
    var signals=new TreeMap<Acceptance,Long>(Comparator.comparing((Acceptance a)->a.key().node())
        .thenComparing(a->a.key().iri()).thenComparing(Acceptance::signal));
    var unread=new HashMap<Key,Long>();
    long read=0,published=0,held=0;
    String last="";
    long[] single;
    try(var unique=new OpenDataUnique(rule.columns().size())){
      for(var row:ordered){
        String id=row.id().toString();
        if(id.compareTo(last)<=0 || ++read>represented)throw new IllegalArgumentException("INVALID_ROW_ORDER");
        last=id;
        var result=selection.select(row);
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
          var field=table.fields().get(key);
          var values=result.values().getOrDefault(key,List.of());
          for(var v:values){
            if(field.controlled()){
              graph.link(subject,key.iri(),v.uri());
            }else graph.literal(subject,key.iri(),v.text(),field.datatype());
          }
          unique.add(index++,values.stream().map(Value::identity).toList());
        }
        csv(csv,line);
        graph.write(ttl,json,published>0);
        published++;
      }
      if(read!=represented)throw new IllegalStateException("UDP_INCOMPLETE_READ");
      single=unique.finish();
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
