package it.comune.trieste.ouf.udp;

import java.util.Arrays;

/** The caller receives only a status. The reason stays in the log: a code or a type and its position, never a value. */
final class FailureTrace {
  private FailureTrace(){}

  static String of(Throwable failure){
    var out=new StringBuilder();
    for(int depth=0;failure!=null && depth<4;depth++,failure=failure.getCause()){
      if(depth>0)out.append(" < ");
      out.append(failure.getClass().getSimpleName());
      String code=failure.getMessage();
      if(code!=null && code.matches("[A-Z][A-Z0-9_]{1,63}"))out.append(':').append(code);
      Arrays.stream(failure.getStackTrace()).filter(f->f.getClassName().startsWith("it.comune.trieste.ouf.")).limit(3)
          .forEach(f->out.append(" at ").append(f.getFileName()).append(':').append(f.getLineNumber()));
    }
    return out.toString();
  }
}
