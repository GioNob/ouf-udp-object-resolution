package it.comune.trieste.ouf.udp;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.Set;
import javax.net.ssl.TrustManagerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;
import software.amazon.awssdk.auth.credentials.*;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.http.*;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.retries.StandardRetryStrategy;
import software.amazon.awssdk.services.s3.*;
import software.amazon.awssdk.utils.AttributeMap;

@Configuration(proxyBeanMethods = false)
@Conditional(S3LakeConfiguration.BucketConfigured.class)
public class S3LakeConfiguration {
  static class BucketConfigured implements Condition {
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
      return !context.getEnvironment().getProperty("ouf.udp.lake.s3.bucket", "").isBlank();
    }
  }

  @Bean(destroyMethod = "close") @Profile("!install")
  S3Client lakeS3Client(@Value("${ouf.udp.lake.s3.region:us-east-1}") String region,
                        @Value("${ouf.udp.lake.s3.endpoint:}") String endpoint,
                        @Value("${ouf.udp.lake.s3.path-style:false}") boolean pathStyle) {
    var builder = S3Client.builder().region(Region.of(region)).credentialsProvider(DefaultCredentialsProvider.create())
        .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(pathStyle).build());
    if (!endpoint.isBlank()) builder.endpointOverride(URI.create(endpoint));
    return builder.build();
  }

  @Bean(destroyMethod = "close") @Profile("install")
  SdkHttpClient lakeTransport(@Value("${ouf.udp.lake.s3.ca-file}") Path ca) {
    try (var input = Files.newInputStream(ca)) {
      var trust = KeyStore.getInstance(KeyStore.getDefaultType());
      trust.load(null, null);
      for (var certificate : CertificateFactory.getInstance("X.509").generateCertificates(input))
        trust.setCertificateEntry("anchor-" + trust.size(), certificate);
      if (trust.size() == 0) throw new IllegalArgumentException();
      var managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
      managers.init(trust);
      // Use the synchronous transport packaged with the SDK, with a dedicated trust store.
      return ServiceLoader.load(SdkHttpService.class).findFirst().orElseThrow().createHttpClientBuilder()
          .buildWithDefaults(AttributeMap.builder()
              .put(SdkHttpConfigurationOption.TLS_TRUST_MANAGERS_PROVIDER, managers::getTrustManagers).build());
    } catch (Exception failure) {
      throw new IllegalStateException("UDP_INSTALL_INVALID field=ouf.udp.lake.s3.ca-file");
    }
  }

  @Bean(destroyMethod = "close") @Profile("install")
  S3Client installS3Client(Environment env, SdkHttpClient lakeTransport) {
    String prefix = "ouf.udp.lake.s3.";
    var credentials = credentials(Path.of(env.getRequiredProperty(prefix + "credentials-file")));
    var endpoint = URI.create(env.getRequiredProperty(prefix + "endpoint"));
    var bucket = env.getRequiredProperty(prefix + "bucket");
    boolean pathStyle = env.getRequiredProperty(prefix + "path-style", Boolean.class);
    return S3Client.builder().httpClient(lakeTransport)
        .region(Region.of(env.getRequiredProperty(prefix + "region")))
        .endpointOverride(endpoint)
        .credentialsProvider(StaticCredentialsProvider.create(credentials))
        .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
        .serviceConfiguration(S3Configuration.builder().chunkedEncodingEnabled(false)
            .pathStyleAccessEnabled(pathStyle).build())
        .overrideConfiguration(c -> c.apiCallTimeout(Duration.ofSeconds(15))
            .addExecutionInterceptor(new Destination(endpoint, bucket, pathStyle))
            .retryStrategy(StandardRetryStrategy.builder().maxAttempts(1).build()))
        .build();
  }

  // The SDK may silently use path addressing for IP literals or non-DNS bucket names.
  private record Destination(URI endpoint, String bucket, boolean pathStyle) implements ExecutionInterceptor {
    @Override public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attributes) {
      var request = context.httpRequest();
      String host = pathStyle ? endpoint.getHost() : bucket + "." + endpoint.getHost();
      String path = request.encodedPath();
      if (!"https".equals(request.protocol()) || !host.equalsIgnoreCase(request.host())
          || request.port() != (endpoint.getPort() < 0 ? 443 : endpoint.getPort())
          || (pathStyle && !path.equals("/" + bucket) && !path.startsWith("/" + bucket + "/")))
        throw new IllegalStateException("UDP_INSTALL_INVALID field=ouf.udp.lake.s3.endpoint");
    }
  }

  static AwsCredentials credentials(Path file) {
    try (var input = Files.newInputStream(UdpInstallConfiguration.readOnly(file))) {
      var properties = new Properties() {
        @Override public synchronized Object put(Object key, Object value) {
          if (containsKey(key)) throw new IllegalArgumentException();
          return super.put(key, value);
        }
      };
      properties.load(input);
      String id = properties.getProperty("accessKeyId"), secret = properties.getProperty("secretAccessKey");
      String token = properties.getProperty("sessionToken");
      if (!Set.of("accessKeyId", "secretAccessKey", "sessionToken").containsAll(properties.stringPropertyNames())
          || id == null || id.isBlank() || secret == null || secret.isBlank() || (token != null && token.isBlank()))
        throw new IllegalArgumentException();
      return token == null ? AwsBasicCredentials.create(id, secret) : AwsSessionCredentials.create(id, secret, token);
    } catch (Exception failure) {
      throw new IllegalStateException("UDP_INSTALL_INVALID field=ouf.udp.lake.s3.credentials-file");
    }
  }
}
