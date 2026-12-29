package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.nio.file.*;
import java.time.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

class CsvOwnerContextTest {
  private ApplicationContextRunner runner(){
    return new ApplicationContextRunner()
        .withPropertyValues("ouf.udp.deferred-visibility.enabled=true","ouf.udp.execution.enabled=true",
            "ouf.udp.lake.tenant-id=tenant","ouf.udp.execution.gateway-url=https://gateway.invalid",
            "ouf.udp.execution.token-file=legacy","ouf.udp.reference-batch.request-bytes=1024",
            "ouf.udp.reference-batch.items=10","ouf.udp.reference-batch.references=10",
            "ouf.udp.reference-batch.bundle-bytes=8192","ouf.udp.reference-batch.verification-attempts=3",
            "ouf.udp.reference-batch.fallback-interval-ms=1","ouf.udp.reference-batch.gateway-interval-ms=1")
        .withBean(JdbcClient.class,()->mock(JdbcClient.class))
        .withBean(TransactionTemplate.class,()->mock(TransactionTemplate.class))
        .withBean(LakeCatalogRepository.class,()->mock(LakeCatalogRepository.class))
        .withBean(LakeLifecycleService.class,()->mock(LakeLifecycleService.class))
        .withBean(ServingSnapshot.class,()->mock(ServingSnapshot.class))
        .withBean(HandoffIntakeService.class,()->mock(HandoffIntakeService.class))
        .withBean(CanonicalMaterializer.class,()->mock(CanonicalMaterializer.class))
        .withBean(FrozenContractValidator.class,()->mock(FrozenContractValidator.class))
        .withBean(ObjectMapper.class,()->new ObjectMapper())
        .withUserConfiguration(PublishedRuntimeConfiguration.class,ReadDeadlines.class,RuntimeIntakeAuthorization.class,LotContract.class,LotHead.class,CsvOwnerClient.class,
            CsvRunAuthority.class,CsvOwnerFailures.class,RuntimeLakeApi.class,LotApi.class,LotIntake.class,
            LotCompatibility.class,LotPromotion.class,CodelistLotRecovery.class);
  }

  @Test void activeCodelistsRequireSafeGateway(){
    var active=runner().withPropertyValues("ouf.udp.codelist-v1-enabled=true");
    for(String url:java.util.List.of("", "https://user@host","https://host/path","https://host?q","https://host#f","ftp://host","bad uri"))
      active.withPropertyValues("ouf.udp.codelist-gateway-url="+url).run(context->{
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasRootCauseMessage("ouf.udp.codelist-gateway-url");
      });
    active.withPropertyValues("ouf.udp.codelist-gateway-url=https://codes.invalid").run(context->assertThat(context).hasNotFailed());
  }

  @Test void ownerComponentsAndTheFourBoundariesLoad(){
    runner()
        .run(context->{
          assertThat(context).hasNotFailed();
          var authority=context.getBean(CsvRunAuthority.class);
          assertThat(context.getBean(LotIntake.class).runs).isSameAs(authority);
          assertThat(context.getBean(LotPromotion.class).runs).isSameAs(authority);
          assertThat(context.getBean(RuntimeLakeApi.class).runs).isSameAs(authority);
        });
  }

  private static void waits(PublishedRuntimeConfiguration gateway,String scope){
    assertThatThrownBy(()->gateway.csvCredential(scope)).isInstanceOfSatisfying(PublicationAccessFailure.class,
        e->assertThat(e.retryable()).isTrue());
  }

  @Test void credentialsAreBoundedSeparateAndReread() throws Exception {
    var directory=Files.createTempDirectory(Path.of("target"),"csv-synthetic-");
    var legacy=Files.writeString(directory.resolve("legacy"),"legacy");
    var gateway=new PublishedRuntimeConfiguration(new ObjectMapper(),"https://gateway.invalid",legacy.toString(),
        "tenant",new ReferenceBatchSettings(100,10,10,100,1,1,1));
    for(String scope:java.util.List.of("ouf.onboarding.configuration.read","ouf.onboarding.lot-run.read",
        "ouf.onboarding.lot-candidate.read")){
      gateway.csvTokens=directory.toString();
      waits(gateway,scope);
      var file=Files.writeString(directory.resolve(scope),"first\n");
      assertThat(gateway.csvCredential(scope)).isEqualTo("first");
      Files.writeString(file,"rotated");
      assertThat(gateway.csvCredential(scope)).isEqualTo("rotated");
      Files.writeString(file,"x".repeat(16385));
      waits(gateway,scope);
      // While the file is being replaced.
      Files.writeString(file,"");
      waits(gateway,scope);
      Files.delete(file);
      waits(gateway,scope);
      gateway.csvTokens="";
      waits(gateway,scope);
    }
    assertThatThrownBy(()->gateway.csvCredential("legacy")).isInstanceOfSatisfying(PublicationAccessFailure.class,
        e->assertThat(e.retryable()).isFalse());
    Files.delete(legacy);
    Files.delete(directory);
  }

  @Test void a21TransientAdmissionIsReturnedToOneDurableScheduler(){
    var handler=new CsvOwnerFailures();
    var failure=PublicationAccessFailure.status(503,"7200",Instant.now());
    var response=handler.failure(failure);
    assertThat(response.getStatusCode().value()).isEqualTo(503);
    assertThat(Long.parseLong(response.getHeaders().getFirst("Retry-After"))).isGreaterThanOrEqualTo(7199);
    assertThat(LotRetry.next(1,failure).toInstant()).isAfterOrEqualTo(failure.retryNotBefore());
    for(int status=500;status<600;status++)
      assertThat(handler.failure(PublicationAccessFailure.status(status,null,Instant.now()))
          .getStatusCode().value()).isEqualTo(503);
    for(int status:new int[]{401,403,404,409,422}){
      assertThat(handler.failure(PublicationAccessFailure.status(status,null,Instant.now()))
          .getStatusCode().value()).isEqualTo(403);
    }
  }
}
