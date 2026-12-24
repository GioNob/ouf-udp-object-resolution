package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.check;

/** The approved hash of every row of a file, in 32 bytes each. */
final class RowHashes {
  private final long[] parts;
  private int filled;

  RowHashes(int rows){parts=new long[Math.multiplyExact(rows,4)];}

  void add(String hash){
    check(filled<parts.length && hash.length()==71 && hash.startsWith("sha256:"));
    for(int i=0;i<4;i++)parts[filled++]=part(hash,i);
  }
  RowHashes complete(){
    check(filled==parts.length);
    return this;
  }
  boolean proves(long ordinal,String hash){
    if(ordinal<0 || ordinal>=parts.length/4)return false;
    for(int i=0;i<4;i++)if(parts[(int)ordinal*4+i]!=part(hash,i))return false;
    return true;
  }
  private static long part(String hash,int i){return Long.parseUnsignedLong(hash,7+16*i,23+16*i,16);}
}
