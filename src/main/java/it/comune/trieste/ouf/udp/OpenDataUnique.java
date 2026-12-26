package it.comune.trieste.ouf.udp;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;

/** Exact frequencies of published cells by canonical digest. Only two anonymous scratch
 * channels, bounded buffers and a single sorted block in memory, even with no duplicates. */
final class OpenDataUnique implements AutoCloseable {
  private static final int BLOCK=8192, SIZE=Integer.BYTES+32;
  private final List<byte[]> block=new ArrayList<>(BLOCK);
  private final long[] result;
  private long count;
  private FileChannel data,other;

  OpenDataUnique(int columns){result=new long[columns];}

  void add(int column,List<String> values) throws IOException {
    if(values.isEmpty())return;
    byte[] digest=HexFormat.of().parseHex(LotContract.hash(values).substring(7));
    block.add(ByteBuffer.allocate(SIZE).putInt(column).put(digest).array());
    if(block.size()==BLOCK)spill();
  }

  private static FileChannel scratch() throws IOException {
    Path path=Files.createTempFile(null,null);
    try{
      return FileChannel.open(path,StandardOpenOption.READ,StandardOpenOption.WRITE,StandardOpenOption.DELETE_ON_CLOSE);
    }catch(IOException failure){
      Files.deleteIfExists(path);
      throw failure;
    }
  }

  private void spill() throws IOException {
    if(data==null)data=scratch();
    block.sort(Arrays::compareUnsigned);
    var buffer=ByteBuffer.allocate(block.size()*SIZE);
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

  private static final class Run {
    final ByteBuffer buffer=ByteBuffer.allocate(512*SIZE);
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
        buffer.clear().limit((int)Math.min(buffer.capacity(),(end-next)*SIZE));
        while(buffer.hasRemaining())if(file.read(buffer,next*SIZE+buffer.position())<0)throw new EOFException();
        buffer.flip();
      }
      first=new byte[SIZE];
      buffer.get(first);
      next++;
    }
  }

  private void merge(long width) throws IOException {
    if(other==null)other=scratch();
    other.position(0);
    var output=ByteBuffer.allocate(BLOCK*SIZE);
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

  long[] finish() throws IOException {
    if(data==null)block.sort(Arrays::compareUnsigned);
    else{
      if(!block.isEmpty())spill();
      for(long width=BLOCK;width<count;width*=2)merge(width);
    }
    var run=data==null?null:new Run(data,0,count);
    byte[] previous=null;
    boolean single=false;
    for(long i=0;i<=(run==null?block.size():count);i++){
      byte[] current=run==null?(i==block.size()?null:block.get((int)i)):run.first;
      if(!Arrays.equals(current,previous)){
        if(single)result[ByteBuffer.wrap(previous).getInt()]++;
        single=true;
      }else single=false;
      previous=current;
      if(run!=null)run.advance();
    }
    return result;
  }

  @Override public void close() throws IOException {
    try{if(data!=null)data.close();}
    finally{if(other!=null)other.close();}
  }
}
