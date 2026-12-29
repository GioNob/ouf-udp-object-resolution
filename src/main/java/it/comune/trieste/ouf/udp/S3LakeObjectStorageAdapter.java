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
  private static void limit(software.amazon.awssdk.awscore.AwsRequest.Builder request,int seconds){
    if(OwnerDeadline.current.get()!=null)
      request.overrideConfiguration(c->c.apiCallTimeout(OwnerDeadline.limit(seconds)));
  }
  private final S3Client s3;private final String bucket;
  public S3LakeObjectStorageAdapter(S3Client s3,@Value("${ouf.udp.lake.s3.bucket}") String bucket){this.s3=s3;this.bucket=bucket;}
  @org.springframework.beans.factory.annotation.Autowired
  org.springframework.beans.factory.ObjectProvider<software.amazon.awssdk.services.s3.S3AsyncClient> ownerRawClient;

  @org.springframework.beans.factory.annotation.Autowired
  @org.springframework.beans.factory.annotation.Qualifier("originalClient")
  org.springframework.beans.factory.ObjectProvider<S3Client> originalClient;

  @org.springframework.beans.factory.annotation.Autowired
  @org.springframework.beans.factory.annotation.Qualifier("exportClient")
  org.springframework.beans.factory.ObjectProvider<S3Client> exportClient;

  // Storage compares the bytes it receives with this checksum before creating the object.
  @Override public void putOriginal(String key,java.io.InputStream body,long size,String media,String hash){
    var sum=Base64.getEncoder().encodeToString(HexFormat.of().parseHex(hash.substring(7)));
    var request=PutObjectRequest.builder().bucket(bucket).key(key).contentType(media).contentLength(size)
        .metadata(Map.of(HASH,hash)).checksumSHA256(sum).ifNoneMatch("*");
    original(()->{
      try{
        var client=originalClient.getObject();
        limit(request,S3LakeConfiguration.ORIGINAL_SECONDS);
        return client.putObject(request.build(),RequestBody.fromInputStream(body,size));
      }
      catch(S3Exception collision){
        if(collision.statusCode()==412)return null;
        throw collision;
      }
    });
  }

  @Override public Optional<StoredObject> prove(String key){
    return original(()->{
      try{
        var client=originalClient.getObject();
        var head=client.headObject(r->{
          r.bucket(bucket).key(key).checksumMode(ChecksumMode.ENABLED);
          limit(r,S3LakeConfiguration.ORIGINAL_SECONDS);
        });
        String sum=head.checksumSHA256();
        String hash=sum!=null && sum.matches("[A-Za-z0-9+/]{43}=")
            ?"sha256:"+HexFormat.of().formatHex(Base64.getDecoder().decode(sum)):digest(client,key);
        return Optional.of(new StoredObject(key,hash,head.contentLength(),true));
      }catch(S3Exception missing){
        if(missing.statusCode()==404)return Optional.<StoredObject>empty();
        throw missing;
      }
    });
  }

  @Override public java.io.InputStream open(String key,Range range){
    var request=GetObjectRequest.builder().bucket(bucket).key(key);
    if(range!=null)request.range("bytes="+range.first()+"-"+range.last());
    return original(()->exportClient.getObject().getObject(request.build()));
  }

  // Storage without checksums: read the bytes back, a block at a time.
  private String digest(S3Client client,String key){
    try(var body=new java.security.DigestInputStream(client.getObject(r->{
          r.bucket(bucket).key(key);
          limit(r,S3LakeConfiguration.ORIGINAL_SECONDS);
        }),
        java.security.MessageDigest.getInstance("SHA-256"))){
      body.transferTo(java.io.OutputStream.nullOutputStream());
      return "sha256:"+HexFormat.of().formatHex(body.getMessageDigest().digest());
    }catch(java.io.IOException interrupted){throw PublicationAccessFailure.network();}
    catch(java.security.NoSuchAlgorithmException unavailable){throw new IllegalStateException(unavailable);}
  }

  // Repeating is always safe here, so every storage failure is a wait (D-155), also those of unknown cause.
  private static <T> T original(java.util.function.Supplier<T> action){
    try{return action.get();}
    catch(S3Exception e){
      var details=e.awsErrorDetails();
      var response=details==null?null:details.sdkHttpResponse();
      throw PublicationAccessFailure.deferred(PublicationAccessFailure.readable(
          response==null?null:response.firstMatchingHeader("Retry-After").orElse(null),java.time.Instant.now()));
    }catch(software.amazon.awssdk.core.exception.SdkException e){throw PublicationAccessFailure.network();}
  }

  @Override public RawPut prepareRaw(String key,byte[] content,String media,String hash){
    var request=PutObjectRequest.builder().bucket(bucket).key(key).contentType(media).contentLength((long)content.length)
        .metadata(Map.of(HASH,hash)).ifNoneMatch("*").build();
    var client=ownerRawClient.getObject();
    var body=software.amazon.awssdk.core.async.AsyncRequestBody.fromBytes(content);
    return ()->{
      try{
        var put=request.toBuilder();
        limit(put,15);
        return client.putObject(put.build(),body).handle((response,error)->{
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
        return PublicationAccessFailure.deferred(PublicationAccessFailure.readable(delay,java.time.Instant.now()));
      return PublicationAccessFailure.status(error.statusCode(),delay,java.time.Instant.now());
    }
    // Storage has not answered: names, connection, certificate, credentials of our own side. Nobody has refused.
    for(Throwable e=cause;e!=null;e=e.getCause())
      if(e instanceof software.amazon.awssdk.core.exception.SdkException || e instanceof java.io.IOException
          || e instanceof java.util.concurrent.TimeoutException || e instanceof java.security.cert.CertificateException)
        return PublicationAccessFailure.network();
    return PublicationAccessFailure.invalid();
  }
  public StoredObject put(String key,byte[] content,String mediaType,String expectedHash){
    var request=PutObjectRequest.builder().bucket(bucket).key(key).contentType(mediaType)
        .contentLength((long)content.length).metadata(Map.of(HASH,expectedHash));
    limit(request,30);
    s3.putObject(request.build(),RequestBody.fromBytes(content));
    return head(key).orElseThrow(()->new IllegalStateException("UDP_LAKE_OBJECT_MISSING_AFTER_PUT"));
  }
  public Optional<StoredObject> head(String key){
    var request=HeadObjectRequest.builder().bucket(bucket).key(key);
    limit(request,30);
    try{
      var h=s3.headObject(request.build());
      String hash=h.metadata().get(HASH);
      return Optional.of(new StoredObject(key,hash,h.contentLength(),hash!=null&&!hash.isBlank()));
    }catch(NoSuchKeyException e){return Optional.empty();}
    catch(S3Exception e){if(e.statusCode()==404)return Optional.empty();throw e;}
  }
  public byte[] read(String key){
    var request=GetObjectRequest.builder().bucket(bucket).key(key);
    limit(request,30);
    return s3.getObjectAsBytes(request.build()).asByteArray();
  }
  public Collection<StoredObject> inventory(){List<StoredObject> result=new ArrayList<>();String token=null;do{ListObjectsV2Response page=s3.listObjectsV2(ListObjectsV2Request.builder().bucket(bucket).continuationToken(token).build());for(S3Object o:page.contents())head(o.key()).ifPresent(result::add);token=page.nextContinuationToken();}while(token!=null);return result;}
  public void delete(String key){s3.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(key).build());}
}
