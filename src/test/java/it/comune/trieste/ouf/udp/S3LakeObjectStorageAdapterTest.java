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

  @Test void missingHeadIsNotInventedAsDurable(){S3Client s3=mock(S3Client.class);when(s3.headObject(any(HeadObjectRequest.class))).thenThrow(S3Exception.builder().statusCode(404).build());assertThat(new S3LakeObjectStorageAdapter(s3,"bucket").head("missing")).isEmpty();}
}

