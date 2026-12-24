package it.comune.trieste.ouf.udp;

import java.util.UUID;

/**
 * Some numbers for each digest, side by side in arrays: 16 bytes for the digest and 8 for each number, about 1.7 times that
 * with the free places. A map of texts takes some 170 bytes for an entry. Several threads may use it together.
 */
final class Digests {
  /** The first half of a SHA-256, or an identifier. */
  record Digest(long high,long low){
    static Digest of(String hash){
      int at=hash.length()-64;
      return new Digest(Long.parseUnsignedLong(hash,at,at+16,16),Long.parseUnsignedLong(hash,at+16,at+32,16));
    }
    static Digest of(UUID id){return new Digest(id.getMostSignificantBits(),id.getLeastSignificantBits());}
    UUID uuid(){return new UUID(high,low);}
  }
  /** Sees or changes the numbers of one digest: table[at] is the first. A new digest starts from zeros. */
  interface Numbers {void at(long[] table,int at);}

  private static final int SEGMENTS=64;
  // Each part grows by itself: the copy of one never doubles the memory of all.
  private static final class Segment {
    long[] table;
    int size;
  }
  private final int width;
  private final Segment[] segments=new Segment[SEGMENTS];

  /** @param numbers how many for each digest */
  Digests(int numbers){
    width=2+numbers;
    for(int i=0;i<SEGMENTS;i++)segments[i]=new Segment();
  }

  // The identifiers of version 3 and 4 have fixed bits, always the same: mix before choosing a place.
  private static long mixed(Digest key){
    long h=(key.high()^Long.rotateLeft(key.low(),32))*0x9E3779B97F4A7C15L;
    return h^h>>>32;
  }
  // The place of the digest, or of the free place where it goes, always present because no table is ever full.
  private int place(long[] table,Digest key,long mixed){
    int places=table.length/width;
    int at=(int)Long.remainderUnsigned(mixed>>>6,places)*width;
    while((table[at]!=key.high() || table[at+1]!=key.low()) && (table[at]!=0 || table[at+1]!=0)){
      at+=width;
      if(at==table.length)at=0;
    }
    return at;
  }
  private void grow(Segment segment){
    var old=segment.table;
    int places=old==null?4:old.length/width;
    segment.table=new long[(places+places/2+1)*width];
    if(old!=null)for(int from=0;from<old.length;from+=width)if(old[from]!=0 || old[from+1]!=0){
      var key=new Digest(old[from],old[from+1]);
      System.arraycopy(old,from,segment.table,place(segment.table,key,mixed(key)),width);
    }
  }

  /** True when the digest was not there. */
  boolean update(Digest key,Numbers change){
    // Zeros mark a free place.
    if(key.high()==0 && key.low()==0)throw LotContract.invalid();
    long mixed=mixed(key);
    var segment=segments[(int)(mixed&SEGMENTS-1)];
    synchronized(segment){
      if(segment.table==null || (segment.size+1)*width*4L>segment.table.length*3L)grow(segment);
      int at=place(segment.table,key,mixed);
      boolean added=segment.table[at]==0 && segment.table[at+1]==0;
      if(added){
        segment.table[at]=key.high();
        segment.table[at+1]=key.low();
        segment.size++;
      }
      change.at(segment.table,at+2);
      return added;
    }
  }
  /** False, and no call, when the digest is not there. */
  boolean read(Digest key,Numbers use){
    long mixed=mixed(key);
    var segment=segments[(int)(mixed&SEGMENTS-1)];
    synchronized(segment){
      if(segment.table==null)return false;
      int at=place(segment.table,key,mixed);
      if(segment.table[at]==0 && segment.table[at+1]==0)return false;
      use.at(segment.table,at+2);
      return true;
    }
  }

  private static final Numbers NONE=(table,at)->{};
  boolean add(Digest key){return update(key,NONE);}
  boolean contains(Digest key){return read(key,NONE);}
  void count(Digest key,long more){update(key,(table,at)->table[at]+=more);}
  /** The first number, zero for a digest that is not there. */
  long number(Digest key){
    var found=new long[1];
    read(key,(table,at)->found[0]=table[at]);
    return found[0];
  }

  long size(){
    long size=0;
    for(var segment:segments)synchronized(segment){size+=segment.size;}
    return size;
  }
  interface Each {void entry(Digest key,long[] table,int at);}
  /** In no order. The table is only for reading. */
  void each(Each use){
    for(var segment:segments)synchronized(segment){
      if(segment.table!=null)for(int at=0;at<segment.table.length;at+=width)if(segment.table[at]!=0 || segment.table[at+1]!=0)
        use.entry(new Digest(segment.table[at],segment.table[at+1]),segment.table,at+2);
    }
  }
}
