package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.JSON;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** What the rows say of the objects they link to. The same object comes back from many rows:
 * its statements wait on disk and are written once, by object, after the last row. */
final class OpenDataObjects implements AutoCloseable {
  /** @param datatype null for a link */
  private record Statement(String property,String value,String datatype){}
  // Object, place of the property, digest of the statement. Then where its text is.
  private static final int KEY=16+Integer.BYTES+32,SIZE=KEY+Long.BYTES+Integer.BYTES;
  private static final int RECENT=4096,PIECE=1024;
  private final OpenDataSort statements=new OpenDataSort(SIZE);
  // Only spares disk: a repetition it has forgotten is dropped after the sort.
  private final Map<ByteBuffer,Boolean> recent=new LinkedHashMap<>(16,.75f,true){
    @Override protected boolean removeEldestEntry(Map.Entry<ByteBuffer,Boolean> eldest){return size()>RECENT;}
  };
  private FileChannel texts;
  private OutputStream append;
  private long length;

  void add(UUID object,int place,String property,String value,String datatype) throws IOException {
    var digest=HexFormat.of().parseHex(LotContract.hash(Arrays.asList(property,value,datatype)).substring(7));
    var record=ByteBuffer.allocate(SIZE).putLong(object.getMostSignificantBits()).putLong(object.getLeastSignificantBits())
        .putInt(place).put(digest);
    if(recent.put(ByteBuffer.wrap(Arrays.copyOf(record.array(),KEY)),true)!=null)return;
    if(texts==null){
      texts=OpenDataSort.scratch();
      append=new BufferedOutputStream(Channels.newOutputStream(texts));
    }
    byte[] text=JSON.writeValueAsBytes(new Statement(property,value,datatype));
    append.write(text);
    statements.add(record.putLong(length).putInt(text.length).array());
    length+=text.length;
  }

  void write(String base,Writer turtle,Writer json,boolean comma) throws IOException {
    if(texts==null)return;
    append.flush();
    var out=new OpenDataSort.Sink(){
      OpenDataRdf graph=new OpenDataRdf();
      byte[] previous;
      boolean separated=comma;
      int held;
      @Override public void accept(byte[] record) throws IOException {
        if(previous!=null && Arrays.equals(record,0,KEY,previous,0,KEY))return;
        // One object at a time, and a bounded part of one with very many links.
        if(previous!=null && (held==PIECE || !Arrays.equals(record,0,16,previous,0,16)))flush();
        previous=record;
        held++;
        var fields=ByteBuffer.wrap(record);
        String subject=base+new UUID(fields.getLong(),fields.getLong());
        var text=ByteBuffer.allocate(fields.getInt(KEY+Long.BYTES));
        OpenDataSort.read(texts,text,fields.getLong(KEY));
        var statement=JSON.readValue(new String(text.array(),StandardCharsets.UTF_8),Statement.class);
        if(statement.datatype()==null)graph.link(subject,statement.property(),statement.value());
        else graph.literal(subject,statement.property(),statement.value(),statement.datatype());
      }
      void flush() throws IOException {
        graph.write(turtle,json,separated);
        separated=true;
        graph=new OpenDataRdf();
        held=0;
      }
    };
    statements.forEach(out);
    out.flush();
  }

  @Override public void close() throws IOException {
    try{statements.close();}
    finally{if(texts!=null)texts.close();}
  }
}
