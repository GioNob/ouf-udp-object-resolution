package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

class S3LakeObjectStorageAdapterTest {
  @Test void putUsesPrivateProviderDefaultsAndRequiresDurabilityMetadata(){S3Client s3=mock(S3Client.class);when(s3.putObject(any(PutObjectRequest.class),any(RequestBody.class))).thenReturn(PutObjectResponse.builder().build());when(s3.headObject(any(HeadObjectRequest.class))).thenReturn(HeadObjectResponse.builder().contentLength(3L).metadata(Map.of("ouf-content-hash","sha256:abc")).build());var adapter=new S3LakeObjectStorageAdapter(s3,"bucket");var stored=adapter.put("lake/key","raw".getBytes(StandardCharsets.UTF_8),"application/json","sha256:abc");ArgumentCaptor<PutObjectRequest> request=ArgumentCaptor.forClass(PutObjectRequest.class);verify(s3).putObject(request.capture(),any(RequestBody.class));assertThat(request.getValue().acl()).isNull();assertThat(request.getValue().metadata()).containsEntry("ouf-content-hash","sha256:abc");assertThat(stored.durable()).isTrue();}
  @Test void ownerRawUsesOneConditionalPutEvenWhenTheCopyAlreadyExists(){
    var async=mock(software.amazon.awssdk.services.s3.S3AsyncClient.class);
    var provider=mock(org.springframework.beans.factory.ObjectProvider.class);
    when(provider.getObject()).thenReturn(async);
    var adapter=new S3LakeObjectStorageAdapter(mock(S3Client.class),"bucket");
    adapter.ownerRawClient=provider;
    when(async.putObject(any(PutObjectRequest.class),any(software.amazon.awssdk.core.async.AsyncRequestBody.class)))
        .thenReturn(java.util.concurrent.CompletableFuture.failedFuture(S3Exception.builder().statusCode(412).build()));
    var put=adapter.prepareRaw("key",new byte[]{1},"application/json","digest");
    verifyNoInteractions(async);
    put.start().join();
    verify(async).putObject(argThat((PutObjectRequest r)->"*".equals(r.ifNoneMatch()) && "key".equals(r.key())),
        any(software.amazon.awssdk.core.async.AsyncRequestBody.class));
    verifyNoMoreInteractions(async);
  }
  @Test void ownerPutPreservesTransientFailureWithoutDisclosingStorageDetails(){
    var async=mock(software.amazon.awssdk.services.s3.S3AsyncClient.class);
    var provider=mock(org.springframework.beans.factory.ObjectProvider.class);
    when(provider.getObject()).thenReturn(async);
    var adapter=new S3LakeObjectStorageAdapter(mock(S3Client.class),"bucket");
    adapter.ownerRawClient=provider;
    when(async.putObject(any(PutObjectRequest.class),any(software.amazon.awssdk.core.async.AsyncRequestBody.class)))
        .thenReturn(java.util.concurrent.CompletableFuture.failedFuture(
            S3Exception.builder().statusCode(503).message("private detail").build()));
    var put=adapter.prepareRaw("key",new byte[]{1},"application/json","digest");
    assertThatThrownBy(()->put.start().join()).cause().isInstanceOfSatisfying(PublicationAccessFailure.class,f->{
      assertThat(f.retryable()).isTrue();
      assertThat(f.getMessage()).doesNotContain("private detail");
    });
  }

  @Test void onlyAnAnswerOfStorageRefuses(){
    var client=(java.util.function.Function<Throwable,Throwable>)cause->
        software.amazon.awssdk.core.exception.SdkClientException.builder().message("private detail").cause(cause).build();
    var async=mock(software.amazon.awssdk.services.s3.S3AsyncClient.class);
    var provider=mock(org.springframework.beans.factory.ObjectProvider.class);
    when(provider.getObject()).thenReturn(async);
    var adapter=new S3LakeObjectStorageAdapter(mock(S3Client.class),"bucket");
    adapter.ownerRawClient=provider;
    java.util.function.BiConsumer<Throwable,Boolean> check=(failure,wait)->{
      org.assertj.core.api.ThrowingConsumer<PublicationAccessFailure> same=f->{
        assertThat(f.retryable()).as(failure.toString()).isEqualTo(wait);
        assertThat(f.getMessage()).doesNotContain("private detail");
      };
      when(async.putObject(any(PutObjectRequest.class),any(software.amazon.awssdk.core.async.AsyncRequestBody.class)))
          .thenReturn(java.util.concurrent.CompletableFuture.failedFuture(failure));
      var put=adapter.prepareRaw("key",new byte[]{1},"application/json","digest");
      assertThatThrownBy(()->put.start().join()).cause().isInstanceOfSatisfying(PublicationAccessFailure.class,same);
      if(failure instanceof RuntimeException thrown)
        assertThatThrownBy(()->S3LakeObjectStorageAdapter.ownerStorage(()->{throw thrown;}))
            .isInstanceOfSatisfying(PublicationAccessFailure.class,same);
    };
    for(var cause:new Throwable[]{new java.net.UnknownHostException("storage"),new java.io.IOException("closed"),new java.net.ConnectException(),
        new javax.net.ssl.SSLHandshakeException("expired"),null}){
      check.accept(client.apply(cause),true);
      if(cause!=null)check.accept(cause,true);
    }
    var unreadable=software.amazon.awssdk.awscore.exception.AwsErrorDetails.builder().errorCode("SlowDown")
        .sdkHttpResponse(software.amazon.awssdk.http.SdkHttpResponse.builder().statusCode(503).putHeader("Retry-After","presto").build()).build();
    check.accept(S3Exception.builder().statusCode(503).awsErrorDetails(unreadable).build(),true);
    for(int refused:new int[]{400,403,404})check.accept(S3Exception.builder().statusCode(refused).build(),false);
  }

  // The original travels in one conditional request with its checksum, and in blocks: the first bytes reach
  // storage while most of the file has not been read yet.
  @Test void originalIsNotCollectedInMemory() throws Exception {
    byte[] file=new byte[10*1024*1024];
    var read=new java.util.concurrent.atomic.AtomicLong();
    var early=new java.util.concurrent.atomic.AtomicLong(-1);
    var seen=new java.util.concurrent.atomic.AtomicReference<Map<String,String>>();
    var status=new java.util.concurrent.atomic.AtomicInteger(200);
    var server=com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1",0),0);
    server.createContext("/",exchange->{
      try(exchange){
        Thread.sleep(300);
        early.set(read.get());
        var headers=exchange.getRequestHeaders();
        seen.set(Map.of("condition",String.valueOf(headers.getFirst("If-None-Match")),
            "checksum",String.valueOf(headers.getFirst("x-amz-checksum-sha256"))));
        exchange.getRequestBody().readAllBytes();
        exchange.sendResponseHeaders(status.get(),-1);
      }catch(InterruptedException stopped){Thread.currentThread().interrupt();}
    });
    server.start();
    System.setProperty("aws.accessKeyId","synthetic");
    System.setProperty("aws.secretAccessKey","synthetic");
    try(var client=new S3LakeConfiguration().originalClient("us-east-1","http://127.0.0.1:"+server.getAddress().getPort(),true)){
      var provider=mock(org.springframework.beans.factory.ObjectProvider.class);
      when(provider.getObject()).thenReturn(client);
      var adapter=new S3LakeObjectStorageAdapter(mock(S3Client.class),"bucket");
      adapter.originalClient=provider;
      Runnable send=()->{
        read.set(0);
        adapter.putOriginal("key",new java.io.ByteArrayInputStream(file){
          @Override public synchronized int read(byte[] b,int off,int len){
            int n=super.read(b,off,len);
            read.addAndGet(Math.max(n,0));
            return n;
          }
        },file.length,"text/csv",RuntimeLakeApi.hash(file));
      };
      send.run();
      assertThat(early.get()).isBetween(0L,file.length/2L);
      assertThat(read.get()).isEqualTo(file.length);
      assertThat(seen.get()).isEqualTo(Map.of("condition","*","checksum",java.util.Base64.getEncoder().encodeToString(
          java.util.HexFormat.of().parseHex(RuntimeLakeApi.hash(file).substring(7)))));
      status.set(412);
      send.run();
      for(int temporary:new int[]{403,409,503}){
        status.set(temporary);
        assertThatThrownBy(send::run).isInstanceOfSatisfying(PublicationAccessFailure.class,e->assertThat(e.retryable()).isTrue());
      }
      server.stop(0);
      assertThatThrownBy(send::run).isInstanceOfSatisfying(PublicationAccessFailure.class,e->assertThat(e.retryable()).isTrue());
    }finally{
      server.stop(0);
      System.clearProperty("aws.accessKeyId");
      System.clearProperty("aws.secretAccessKey");
    }
  }

  @Test void missingHeadIsNotInventedAsDurable(){S3Client s3=mock(S3Client.class);when(s3.headObject(any(HeadObjectRequest.class))).thenThrow(S3Exception.builder().statusCode(404).build());assertThat(new S3LakeObjectStorageAdapter(s3,"bucket").head("missing")).isEmpty();}
}

