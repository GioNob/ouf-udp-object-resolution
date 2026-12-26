package it.comune.trieste.ouf.udp;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;

/** Fixed-size records in unsigned order. Only two anonymous scratch channels, bounded
 * buffers and a single sorted block in memory, whatever their number. */
final class OpenDataSort implements AutoCloseable {
  interface Sink { void accept(byte[] record) throws IOException; }
  private static final int BLOCK=8192;
  private final List<byte[]> block=new ArrayList<>(BLOCK);
  private final int size;
  private long count;
  private FileChannel data,other;

  OpenDataSort(int size){this.size=size;}

  void add(byte[] record) throws IOException {
    block.add(record);
    if(block.size()==BLOCK)spill();
  }

  static FileChannel scratch() throws IOException {
    Path path=Files.createTempFile(null,null);
    try{
      return FileChannel.open(path,StandardOpenOption.READ,StandardOpenOption.WRITE,StandardOpenOption.DELETE_ON_CLOSE);
    }catch(IOException failure){
      Files.deleteIfExists(path);
      throw failure;
    }
  }

  static void read(FileChannel channel,ByteBuffer buffer,long from) throws IOException {
    int start=buffer.position();
    while(buffer.hasRemaining())
      if(channel.read(buffer,from+buffer.position()-start)<0)throw new EOFException();
    buffer.flip();
  }

  private void spill() throws IOException {
    if(data==null)data=scratch();
    block.sort(Arrays::compareUnsigned);
    var buffer=ByteBuffer.allocate(block.size()*size);
    block.forEach(buffer::put);
    write(data,buffer);
    count+=block.size();
    block.clear();
  }

  private static void write(FileChannel channel,ByteBuffer buffer) throws IOException {
    buffer.flip();
    while(buffer.hasRemaining())channel.write(buffer);
    buffer.clear();
  }

  private final class Run {
    final ByteBuffer buffer=ByteBuffer.allocate(512*size);
    final FileChannel file;
    final long end;
    long next;
    byte[] first;
    Run(FileChannel file,long from,long end) throws IOException {
      this.file=file;
      this.next=from;
      this.end=end;
      buffer.limit(0);
      advance();
    }
    void advance() throws IOException {
      if(next>=end){first=null;return;}
      if(!buffer.hasRemaining()){
        buffer.clear().limit((int)Math.min(buffer.capacity(),(end-next)*size));
        read(file,buffer,next*size);
      }
      first=new byte[size];
      buffer.get(first);
      next++;
    }
  }

  private void merge(long width) throws IOException {
    if(other==null)other=scratch();
    other.position(0);
    var output=ByteBuffer.allocate(BLOCK*size);
    for(long start=0;start<count;start+=2*width){
      var a=new Run(data,start,Math.min(start+width,count));
      var b=new Run(data,start+width,Math.min(start+2*width,count));
      while(a.first!=null || b.first!=null){
        var run=b.first==null || a.first!=null && Arrays.compareUnsigned(a.first,b.first)<=0?a:b;
        output.put(run.first);
        if(!output.hasRemaining())write(other,output);
        run.advance();
      }
    }
    write(other,output);
    var swap=data;
    data=other;
    other=swap;
  }

  /** Once, after the last record. */
  void forEach(Sink sink) throws IOException {
    if(data==null){
      block.sort(Arrays::compareUnsigned);
      for(var record:block)sink.accept(record);
      return;
    }
    if(!block.isEmpty())spill();
    for(long width=BLOCK;width<count;width*=2)merge(width);
    for(var run=new Run(data,0,count);run.first!=null;run.advance())sink.accept(run.first);
  }

  @Override public void close() throws IOException {
    try{if(data!=null)data.close();}
    finally{if(other!=null)other.close();}
  }
}
