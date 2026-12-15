package it.comune.trieste.ouf.udp;

import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

@Component
@ConditionalOnExpression("'${ouf.udp.lake.s3.bucket:}'.length() > 0")
public class S3LakeObjectStorageAdapter implements LakeObjectStoragePort {
  private static final String HASH="ouf-content-hash";
  private final S3Client s3;private final String bucket;
  public S3LakeObjectStorageAdapter(S3Client s3,@Value("${ouf.udp.lake.s3.bucket}") String bucket){this.s3=s3;this.bucket=bucket;}
  @org.springframework.beans.factory.annotation.Autowired
  org.springframework.beans.factory.ObjectProvider<software.amazon.awssdk.services.s3.S3AsyncClient> ownerRawClient;

  @Override public RawPut prepareRaw(String key,byte[] content,String media,String hash){
    var request=PutObjectRequest.builder().bucket(bucket).key(key).contentType(media).contentLength((long)content.length)
        .metadata(Map.of(HASH,hash)).ifNoneMatch("*").build();
    var client=ownerRawClient.getObject();
    var body=software.amazon.awssdk.core.async.AsyncRequestBody.fromBytes(content);
    return ()->{
      try{
        return client.putObject(request,body).handle((response,error)->{
          if(error==null)return null;
          Throwable cause=unwrap(error);
          // Conditional collision: require full metadata and byte verification below.
          if(cause instanceof S3Exception e && e.statusCode()==412)return null;
          throw failure(cause);
        });
      }catch(software.amazon.awssdk.core.exception.SdkException e){throw failure(e);}
    };
  }

  private static Throwable unwrap(Throwable error){
    while(error instanceof java.util.concurrent.CompletionException && error.getCause()!=null)error=error.getCause();
    return error;
  }

  // Only OWNER calls translate S3 errors into the submitting job's bounded wait.
  static <T> T ownerStorage(java.util.function.Supplier<T> action){
    try{return action.get();}
    catch(software.amazon.awssdk.core.exception.SdkException e){throw failure(e);}
  }

  private static PublicationAccessFailure failure(Throwable cause){
    if(cause instanceof S3Exception error){
      var details=error.awsErrorDetails();
      var response=details==null?null:details.sdkHttpResponse();
      String delay=response==null?null:response.firstMatchingHeader("Retry-After").orElse(null);
      if(error.statusCode()==409 && details!=null && "ConditionalRequestConflict".equals(details.errorCode()))
        return PublicationAccessFailure.deferred(PublicationAccessFailure.retryAfter(delay,java.time.Instant.now()));
      return PublicationAccessFailure.status(error.statusCode(),delay,java.time.Instant.now());
    }
    for(Throwable e=cause;e!=null;e=e.getCause()){
      if(e instanceof javax.net.ssl.SSLException || e instanceof java.security.cert.CertificateException)
        return PublicationAccessFailure.invalid();
      if(e instanceof software.amazon.awssdk.core.exception.ApiCallTimeoutException
          || e instanceof software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException
          || e instanceof java.util.concurrent.TimeoutException || e instanceof java.net.SocketTimeoutException
          || e instanceof java.net.SocketException || e instanceof java.io.EOFException)
        return PublicationAccessFailure.network();
    }
    return PublicationAccessFailure.invalid();
  }
  public StoredObject put(String key,byte[] content,String mediaType,String expectedHash){s3.putObject(PutObjectRequest.builder().bucket(bucket).key(key).contentType(mediaType).contentLength((long)content.length).metadata(Map.of(HASH,expectedHash)).build(),RequestBody.fromBytes(content));return head(key).orElseThrow(()->new IllegalStateException("UDP_LAKE_OBJECT_MISSING_AFTER_PUT"));}
  public Optional<StoredObject> head(String key){try{HeadObjectResponse h=s3.headObject(HeadObjectRequest.builder().bucket(bucket).key(key).build());String hash=h.metadata().get(HASH);return Optional.of(new StoredObject(key,hash,h.contentLength(),hash!=null&&!hash.isBlank()));}catch(NoSuchKeyException e){return Optional.empty();}catch(S3Exception e){if(e.statusCode()==404)return Optional.empty();throw e;}}
  public byte[] read(String key){return s3.getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key(key).build()).asByteArray();}
  public Collection<StoredObject> inventory(){List<StoredObject> result=new ArrayList<>();String token=null;do{ListObjectsV2Response page=s3.listObjectsV2(ListObjectsV2Request.builder().bucket(bucket).continuationToken(token).build());for(S3Object o:page.contents())head(o.key()).ifPresent(result::add);token=page.nextContinuationToken();}while(token!=null);return result;}
  public void delete(String key){s3.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(key).build());}
}
