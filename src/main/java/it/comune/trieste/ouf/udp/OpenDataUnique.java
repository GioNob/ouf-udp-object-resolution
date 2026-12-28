package it.comune.trieste.ouf.udp;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.*;

/** Exact frequencies of published cells by canonical digest. */
final class OpenDataUnique implements AutoCloseable {
  private static final int SIZE=Integer.BYTES+32;
  private final OpenDataSort cells=new OpenDataSort(SIZE);
  private final long[] result;
  private byte[] previous;
  private boolean single;

  OpenDataUnique(int columns){result=new long[columns];}

  void add(int column,List<String> values) throws IOException {
    if(values.isEmpty())return;
    byte[] digest=HexFormat.of().parseHex(LotContract.hash(values).substring(7));
    cells.add(ByteBuffer.allocate(SIZE).putInt(column).put(digest).array());
  }

  private void next(byte[] current){
    boolean repeated=Arrays.equals(current,previous);
    if(!repeated && single)result[ByteBuffer.wrap(previous).getInt()]++;
    single=!repeated;
    previous=current;
  }

  long[] finish() throws IOException {
    cells.forEach(this::next);
    if(previous!=null)next(null);
    return result;
  }

  @Override public void close() throws IOException {cells.close();}
}
