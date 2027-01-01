package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;

class OpenDataStateTest {
  @Test void tooEarlyHonoursTheServerFloor(){
    var now=Instant.parse("2026-01-01T00:00:00Z");
    var failure=PublicationAccessFailure.status(425,"3600",now);
    assertThat(LotRetry.next(1,failure,now).toInstant()).isAfterOrEqualTo(now.plusSeconds(3600));
  }

  @Test void unavailableIsNeverARefusalAndMalformedDelaysFallBackToTheSchedule(){
    var now=Instant.EPOCH;
    var random=new Random(700);
    for(int status:new int[]{401,403,408,425,429,500,503,599}){
      for(String after:List.of("bad","99999999999999")){
        var failure=PublicationAccessFailure.status(status,after,now);
        assertThat(LotRetry.of(failure).temporary()).isTrue();
        assertThat(LotRetry.publication(0,null,failure,now,random).toInstant())
            .isBetween(now.plusSeconds(5),now.plusSeconds(6));
      }
    }
    for(var failure:List.of(PublicationAccessFailure.network(),PublicationAccessFailure.credential(),
        new java.io.UncheckedIOException(new java.io.IOException()),new IllegalStateException()))
      assertThat(LotRetry.of(failure).temporary()).isTrue();
    assertThat(LotRetry.of(new IllegalArgumentException("INVALID_OPEN_DATA_RULE")).temporary()).isFalse();
  }

  @Test void backoffContinuesForWeeksAndSpreadsThreeThousandIdenticalDeadlines(){
    var random=new Random(700);
    var now=Instant.EPOCH;
    int[] seconds={5,15,60,300,900};
    for(int failures=0;failures<3000;failures++){
      var due=LotRetry.publication(failures,Instant.EPOCH,PublicationAccessFailure.network(),now,random).toInstant();
      int base=seconds[Math.min(failures,4)];
      if(base==900)assertThat(due).isEqualTo(now.plusSeconds(900));
      else assertThat(due).isBetween(now.plusSeconds(base),now.plusMillis(base*1200L));
      now=due;
    }
    assertThat(now).isAfter(Instant.EPOCH.plus(Duration.ofDays(28)));
    var floor=now.plusSeconds(7200);
    var ticks=new HashMap<Long,Integer>();
    for(int i=0;i<3000;i++){
      var due=LotRetry.publication(1,Instant.EPOCH,PublicationAccessFailure.deferred(floor),now,random).toInstant();
      assertThat(due).isBetween(floor,floor.plusSeconds(180));
      ticks.merge(Duration.between(floor,due).toSeconds()/2,1,Integer::sum);
    }
    assertThat(ticks.size()).isGreaterThanOrEqualTo(90);
    assertThat(Collections.max(ticks.values())).isLessThan(80);
  }

  @Test void contractExamples() throws Exception {
    try(var input=getClass().getResourceAsStream("/open-data/open-data.json")){
      var contract=decode(input.readAllBytes());
      assertThat(hash(contract)).isEqualTo("sha256:45869aeb15c8f0a10316111693a0c29bc137b66d836653664f00ef9f2c9ecde3");
      // The codes a person can accept and those counted are the ones UDP knows.
      for(var list:contract.findValues("accepted"))for(var a:list)OpenDataSignals.Signal.valueOf(str(a,"signal"));
      for(var a:contract.at("/cases/2/ack/state/draft/signals"))
        assertThat(OpenDataTable.LOCAL_KEY.iri().equals(str(a,"iri"))).isEqualTo(!a.get("open").asBoolean());
      for(var example:contract.get("cases")){
        assertThat(hash(example.get("body"))).isEqualTo(str(example,"bodyHash"));
        var state=example.at("/ack/state");
        var head=new OpenDataState.Head(state.get("number").asLong(),str(state,"status"),state.get("rule"),null,null,null);
        assertThat(str(head.json(state.get("withdrawn").asBoolean()),"stateHash")).isEqualTo(str(state,"stateHash"));
      }
    }
  }

  @Test void twentyPercentIsAllowedButTwentyOneHoldsThePreviousEdition(){
    var report=JSON.createObjectNode().put("rows",80).put("notIncluded",20).put("toDecide",20);
    assertThat(OpenDataState.hold(OpenDataFixture.CONFIG,report,0)).isNull();
    assertThat(OpenDataState.hold(OpenDataFixture.CONFIG,report,1)).isEqualTo("EXCLUDED_ROWS_UNKNOWN");
    report.put("rows",79).put("notIncluded",21).put("toDecide",21);
    assertThat(OpenDataState.hold(OpenDataFixture.CONFIG,report,0)).isEqualTo("TOO_MANY_HELD");
    assertThat(OpenDataState.hold(OpenDataFixture.CONFIG,JSON.createObjectNode(),1)).isEqualTo("EMPTY");
  }

  @Test void everyFailureHasItsOwnCause(){
    for(String code:List.of("COLUMN_NOT_OPEN","LOCATION_NOT_ACCEPTED","COLUMNS_CHANGED","INVALID_OPEN_DATA_RULE"))
      assertThat(OpenDataWorker.cause(new IllegalArgumentException(code))).isEqualTo(code);
    assertThat(OpenDataWorker.cause(new IllegalArgumentException("UNKNOWN_VOCABULARY_ENTRY"))).isEqualTo("INVALID_OPEN_DATA_RULE");
    for(var other:List.of(new IllegalArgumentException("UDP_LAKE_CHECKSUM_MISMATCH"),new IllegalArgumentException("INVALID_ROW_ORDER"),
        new IllegalArgumentException(),new NullPointerException("COLUMNS_CHANGED")))
      assertThat(OpenDataWorker.cause(other)).isEqualTo("EDITION_FAILED");
  }

  @Test void singleRangesAndReplacement(){
    assertThat(OpenDataPublic.range("bytes=2-","a","a",9)).isEqualTo(new LakeObjectStoragePort.Range(2,8));
    assertThat(OpenDataPublic.range("bytes=-3",null,"a",9)).isEqualTo(new LakeObjectStoragePort.Range(6,8));
    assertThat(OpenDataPublic.range("bytes=2-","a","b",9)).isNull();
    assertThatThrownBy(()->OpenDataPublic.range("bytes=9-","b","b",9)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test void aDifferentReaderChangesTheMeaningButAFileDigestDoesNot(){
    var mapping=LotContractTest.vector("esempi/bundle-esclusione");
    var before=OpenDataSource.meaning(mapping);
    mapping.put("bundleHash",hash("another"));
    assertThat(OpenDataSource.meaning(mapping)).isEqualTo(before);
    ((com.fasterxml.jackson.databind.node.ObjectNode)mapping.at("/include/0")).put("reader","TEXT_NFC_TRIM_V1");
    assertThat(OpenDataSource.meaning(mapping)).isNotEqualTo(before);
  }

  @Test @SuppressWarnings("unchecked")
  void s3ForwardsTheByteIntervalWithoutReadingTheBody(){
    var client=org.mockito.Mockito.mock(software.amazon.awssdk.services.s3.S3Client.class);
    var adapter=new S3LakeObjectStorageAdapter(client,"bucket");
    var provider=org.mockito.Mockito.mock(org.springframework.beans.factory.ObjectProvider.class);
    org.mockito.Mockito.when(provider.getObject()).thenReturn(client);
    adapter.exportClient=provider;
    var captured=org.mockito.ArgumentCaptor.forClass(software.amazon.awssdk.services.s3.model.GetObjectRequest.class);
    adapter.open("locator",new LakeObjectStoragePort.Range(7,15));
    org.mockito.Mockito.verify(client).getObject(captured.capture());
    assertThat(captured.getValue().key()).isEqualTo("locator");
    assertThat(captured.getValue().range()).isEqualTo("bytes=7-15");
    org.mockito.Mockito.verifyNoMoreInteractions(client);
  }

  @Test void onlyOnePublicStreamBehindTheCurrentEditionAndPermitGate() throws Exception {
    var path=Path.of("src/main/java",getClass().getPackageName().replace('.','/'));
    try(var files=Files.list(path)){
      var routes=new TreeSet<String>();
      for(var file:files.filter(f->f.toString().endsWith(".java")).toList()){
        String source=Files.readString(file);
        if(source.contains("/api/public/v1/open-data"))routes.add(file.getFileName().toString());
      }
      assertThat(routes).containsExactly("OpenDataPublic.java");
    }
    String source=Files.readString(path.resolve("OpenDataPublic.java"));
    assertThat(source).contains("if(!state.enabled())","OpenDataSource.current(","authorized(name).getFirst()",
        "e.state='PUBLISHED'","rows.snapshot.execute(status->download(name,format))","send(current,format,request,response)")
        .doesNotContain("getObject().read(","getObject().head(","readAllBytes(");
    assertThat(source.split("getObject\\(\\)\\.open\\(",-1)).hasSize(2);
  }
}
