package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotReferenceInstallation.*;
import static it.comune.trieste.ouf.udp.LotReferencesTest.*;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Process boundary test of the actual index projection and checkpoint.
 * Test files carry the pages between JVMs. PostgreSQL fences are exercised
 * separately in LotRuntimeTest. */
class LotReferencesProcessTest {
  @Test void simultaneousProjectionsSurviveAbruptExitAtEveryPage(@TempDir Path dir) throws Exception {
    var classpath=System.getProperty("surefire.test.class.path",System.getProperty("java.class.path"));
    Files.writeString(dir.resolve("args"),"-cp\n\""+classpath.replace('\\','/')+"\"\n"+getClass().getName()+"\n");
    var jobs=new LinkedHashMap<Path,Process>();
    // Three generated inputs. Both plans read a and each has a different destination.
    for(String list:List.of("b","c")){
      for(int cut=0;cut<=3;cut++){
        var job=Files.createDirectory(dir.resolve(list+cut));
        jobs.put(job,start(job,cut));
      }
    }
    try{
      for(var entry:jobs.entrySet()){
        var job=entry.getKey();
        var process=entry.getValue();
        assertThat(process.waitFor(60,TimeUnit.SECONDS)).isTrue();
        boolean clean=job.endsWith("b0") || job.endsWith("c0");
        assertThat(process.exitValue()).isEqualTo(clean?0:91);
        if(!clean)entry.setValue(start(job,0));
      }
      for(var entry:jobs.entrySet()){
        var process=entry.getValue();
        assertThat(process.waitFor(60,TimeUnit.SECONDS)).isTrue();
        assertThat(process.exitValue()).isZero();
        var job=entry.getKey();
        String list=job.getFileName().toString().substring(0,1);
        for(String page:List.of("1","2","3")){
          var actual=Files.readString(job.resolve(page));
          assertThat(actual).isEqualTo(Files.readString(dir.resolve(list+"0").resolve(page)));
          assertThat(read(actual).get(0).at("/key/0").asText()).isEqualTo("01");
        }
      }
    }finally{
      jobs.values().forEach(p->{if(p.isAlive())p.destroyForcibly();});
    }
  }

  private Process start(Path job,int cut) throws Exception {
    return new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
        "-Xmx64m","-XX:ActiveProcessorCount=1","@"+job.getParent().resolve("args"),job.toString(),Integer.toString(cut))
        .redirectError(ProcessBuilder.Redirect.INHERIT).start();
  }

  public static void main(String[] args) throws Exception {
    Path dir=Path.of(args[0]);
    String list=dir.getFileName().toString().substring(0,1);
    var spec=LotReferencesIndexTest.spec();
    ((ObjectNode)spec.at("/rule/a")).put("elenco",list);
    var index=LotReferenceIndex.parse(spec);
    var versions=JSON.createObjectNode().put(list,"1").put("a","1");
    var file=dir.resolve("cursor");
    var cursor=Files.exists(file)?JSON.readValue(file.toFile(),Checkpoint.class):new Checkpoint(null,null,null);
    while(true){
      var next=cursor.next(versions);
      if(next.isEmpty())return;
      var page=next.get();
      int n=page.list().equals("a")?(page.after()==null?1:2):3;
      var batch=JSON.createArrayNode();
      var id=obj(page.list(),n).id();
      index.post(page.list(),id,fields(" 01 ;??","01"),p->batch.add(JSON.<com.fasterxml.jackson.databind.JsonNode>valueToTree(p)));
      Files.writeString(dir.resolve(""+n),batch.toString());
      cursor=new Checkpoint(versions,page.list(),n==1?id:null);
      JSON.writeValue(file.toFile(),cursor);
      if(n==Integer.parseInt(args[1]))Runtime.getRuntime().halt(91);
    }
  }
}
