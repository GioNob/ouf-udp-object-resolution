package it.comune.trieste.ouf.udp;

import java.util.*;

/**
 * The texts that a pattern of a packaged schema accepts at first sight: characters of given sets, one after the other,
 * without alternatives and without turning back. It never refuses: when it is not sure, the regular expression decides.
 */
final class PlainPattern {
  /** ASCII characters, from least to most times. */
  private record Step(long low,long high,int least,int most){
    boolean has(char c){return c<64?(low>>>c&1)!=0:c<128 && (high>>>c-64&1)!=0;}
  }
  private final Step[] steps;
  private PlainPattern(List<Step> steps){this.steps=steps.toArray(Step[]::new);}

  /** Null when the pattern asks for more than this. */
  static PlainPattern of(String pattern){
    if(pattern.length()<3 || pattern.charAt(0)!='^' || !pattern.endsWith("$") || pattern.charAt(pattern.length()-2)=='\\')return null;
    try{return new PlainPattern(new Reader(pattern.substring(1,pattern.length()-1)).steps());}
    catch(Unsupported other){return null;}
  }

  boolean surely(String text){
    int at=0,end=text.length();
    for(var step:steps){
      int from=at,limit=step.most<end-at?at+step.most:end;
      while(at<limit && step.has(text.charAt(at)))at++;
      if(at-from<step.least)return false;
    }
    return at==end;
  }

  private static final class Unsupported extends RuntimeException {
    Unsupported(){super(null,null,false,false);}
  }
  private static final class Reader {
    private final String text;
    private int at;
    Reader(String text){this.text=text;}

    private char next(){
      if(at>=text.length())throw new Unsupported();
      return text.charAt(at++);
    }
    private boolean taken(String expected){
      if(!text.startsWith(expected,at))return false;
      at+=expected.length();
      return true;
    }

    List<Step> steps(){
      var steps=new ArrayList<Step>();
      while(at<text.length()){
        if(taken("(?:")){
          int end=text.indexOf(')',at);
          if(end<0)throw new Unsupported();
          var inside=new Reader(text.substring(at,end)).steps();
          at=end+1;
          int[] times=times();
          // Another number of times would need to turn back.
          if(times[0]!=times[1] || times[0]>16)throw new Unsupported();
          for(int n=0;n<times[0];n++)steps.addAll(inside);
          continue;
        }
        long[] set=taken("[")?set():one();
        int[] times=times();
        steps.add(new Step(set[0],set[1],times[0],times[1]));
      }
      return steps;
    }

    private int[] times(){
      int[] times={1,1};
      if(taken("*"))times=new int[]{0,Integer.MAX_VALUE};
      else if(taken("+"))times=new int[]{1,Integer.MAX_VALUE};
      else if(taken("?"))times=new int[]{0,1};
      else if(taken("{")){
        int end=text.indexOf('}',at);
        if(end<0)throw new Unsupported();
        String[] numbers=text.substring(at,end).split(",",-1);
        at=end+1;
        if(numbers.length>2 || !Arrays.stream(numbers).allMatch(n->n.matches("[0-9]{1,4}")))throw new Unsupported();
        times=new int[]{Integer.parseInt(numbers[0]),Integer.parseInt(numbers[numbers.length-1])};
      }
      // "+?" and "++" are other ways of matching.
      if(at<text.length() && "*+?{".indexOf(text.charAt(at))>=0)throw new Unsupported();
      return times;
    }

    private long[] one(){
      char c=next();
      if("()[]{}*+?|^$.".indexOf(c)>=0)throw new Unsupported();
      return add(new long[2],c=='\\'?escaped():c);
    }
    /** The characters that stand for themselves. */
    private char escaped(){
      char c=next();
      if(Character.isLetterOrDigit(c))throw new Unsupported();
      return c;
    }

    private long[] set(){
      boolean without=taken("^");
      var set=new long[2];
      while(!taken("]")){
        char from=next();
        if(from=='\\' && taken("s")){
          for(char space:" \t\n\u000b\f\r".toCharArray())add(set,space);
          continue;
        }
        if(from=='\\')from=escaped();
        else if(from=='[' || from=='&')throw new Unsupported();
        char to=from;
        // Before the end it is only a character.
        if(at+1<text.length() && text.charAt(at)=='-' && text.charAt(at+1)!=']'){
          at++;
          to=next();
          if(to=='\\')to=escaped();
          else if(to=='[' || to=='&')throw new Unsupported();
        }
        if(from>to || to>127)throw new Unsupported();
        for(char c=from;c<=to;c++)add(set,c);
      }
      return without?new long[]{~set[0],~set[1]}:set;
    }

    private static long[] add(long[] set,char c){
      if(c>127)throw new Unsupported();
      set[c>>6]|=1L<<(c&63);
      return set;
    }
  }
}
