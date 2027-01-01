package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static java.util.concurrent.TimeUnit.SECONDS;

import jakarta.servlet.http.HttpServletResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.mock.web.*;
import org.springframework.transaction.*;
import org.springframework.transaction.support.*;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

class OwnerResponseFilterTest {
  private final AtomicLong now=new AtomicLong();
  private final OwnerResponseFilter filter=new OwnerResponseFilter(now::get);
  private final MockHttpServletResponse response=new MockHttpServletResponse();

  @ParameterizedTest
  @CsvSource({
      "POST,/api/udp/v1/objects/search,10",
      "POST,/api/udp/v1/objects/related-search,10",
      "POST,/api/udp/v1/operations/codelist-doubts,10",
      "POST,/api/udp/v1/operations/acquisition,20",
      "POST,/api/udp/v1/objects/published,15",
      "POST,/api/udp/v1/open-data/preview,15",
      "POST,/api/internal/v1/udp/lot-quarantine/ONBOARDING,10",
      "POST,/api/internal/v1/lake/objects,30",
      "PUT,/api/internal/v1/lake/originals/00000000-0000-0000-0000-000000000001/parts/2,25",
      "POST,/api/internal/v1/udp/lot-manifests,25",
      "POST,/api/internal/v1/udp/lot-handoff-groups,25"})
  void countsAdmissionAndSerializationAndDiscardsLateAnswers(String method,String path,int seconds)throws Exception{
    var request=new MockHttpServletRequest(method,"/udp"+path);
    request.setContextPath("/udp");
    assertThat(OwnerResponseFilter.seconds(request)).isEqualTo(seconds);
    filter.doFilter(request,response,(req,res)->{
      var out=(HttpServletResponse)res;
      now.addAndGet(SECONDS.toNanos(3));
      assertThat(OwnerDeadline.limit(60)).isEqualTo(Duration.ofSeconds(seconds-3).minusMillis(500));
      out.setHeader("Location","private");
      out.setStatus(201);
      out.getOutputStream().write(new byte[]{1,2});
      out.flushBuffer();
      assertThat(response.isCommitted()).isFalse();
      now.addAndGet(SECONDS.toNanos(seconds-3));
    });
    assertThat(response.getStatus()).isEqualTo(503);
    assertThat(response.getHeader("Retry-After")).isEqualTo("5");
    assertThat(response.containsHeader("Location")).isFalse();
    assertThat(response.getContentAsByteArray()).isEmpty();
    assertThat(OwnerDeadline.current.get()).isNull();
    var next=new MockHttpServletResponse();
    filter.doFilter(request,next,(req,res)->res.getOutputStream().write(7));
    assertThat(next.getStatus()).isEqualTo(200);
    assertThat(next.getContentAsByteArray()).containsExactly(7);
  }

  @Test void validationCannotRestartTheAcquisitionBudget()throws Exception{
    var manager=mock(PlatformTransactionManager.class);
    var timeouts=new ArrayList<Integer>();
    when(manager.getTransaction(any())).thenAnswer(call->{
      timeouts.add(call.<TransactionDefinition>getArgument(0).getTimeout());
      return new SimpleTransactionStatus();
    });
    var snapshot=new ServingSnapshot(new TransactionTemplate(manager));
    var req=new MockHttpServletRequest("POST",ObjectSearchReceiptFilter.ACQUISITION_PATH);
    filter.doFilter(req,response,(request,out)->{
      now.set(SECONDS.toNanos(4));
      ServingSnapshot.read(snapshot,null,true,()->{
        now.addAndGet(SECONDS.toNanos(9));
        ServingSnapshot.check(()->now.addAndGet(SECONDS.toNanos(7)));
        return "private";
      });
    });
    assertThat(timeouts).containsExactly(10,6);
    assertThat(response.getStatus()).isEqualTo(503);
  }

  @Test void verificationAndStorageShareOneBudgetAndExpiredRequestsCannotDispatch()throws Exception{
    var client=mock(S3Client.class);
    var storage=new S3LakeObjectStorageAdapter(client,"bucket");
    when(client.headObject(any(HeadObjectRequest.class))).thenAnswer(call->{
      var head=call.<HeadObjectRequest>getArgument(0);
      assertThat(head.overrideConfiguration().orElseThrow().apiCallTimeout()).contains(Duration.ofMillis(7500));
      return HeadObjectResponse.builder().contentLength(1L).build();
    });
    filter.doFilter(new MockHttpServletRequest("POST",RuntimeLakeApi.PATH),response,(req,out)->{
      assertThat(OwnerDeadline.limit(11)).isEqualTo(Duration.ofSeconds(11));
      now.set(SECONDS.toNanos(22));
      storage.head("same-key");
      assertThat(OwnerDeadline.limit(16)).isEqualTo(Duration.ofMillis(7500));
      now.addAndGet(SECONDS.toNanos(8));
      storage.read("same-key");
    });
    verify(client).headObject(any(HeadObjectRequest.class));
    verifyNoMoreInteractions(client);
    assertThat(response.getStatus()).isEqualTo(503);
  }

  @Test void receiptTransactionUsesWhatAdmissionLeft()throws Exception{
    var manager=mock(PlatformTransactionManager.class);
    var timeouts=new ArrayList<Integer>();
    when(manager.getTransaction(any())).thenAnswer(call->{
      timeouts.add(call.<TransactionDefinition>getArgument(0).getTimeout());
      return new SimpleTransactionStatus();
    });
    var service=new GovernedServingService(null,LotContract.JSON,null);
    org.springframework.test.util.ReflectionTestUtils.setField(service,"snapshots",
        new ServingSnapshot(new TransactionTemplate(manager)));
    org.springframework.test.util.ReflectionTestUtils.setField(service,"lots",mock(LotServing.class));
    var tx=new org.springframework.transaction.interceptor.TransactionInterceptor();
    tx.setTransactionManager(manager);
    tx.setTransactionAttributeSource(new org.springframework.transaction.annotation.AnnotationTransactionAttributeSource());
    var proxy=new org.springframework.aop.framework.ProxyFactory(service);
    proxy.addAdvice(tx);
    var actor=new ServingAuthorizationContext("HUMAN","a","t",java.util.Set.of("urban.object.search"),
        java.util.Set.of("OPEN"),"d","c");
    filter.doFilter(new MockHttpServletRequest("POST",ObjectSearchReceiptFilter.PATH),response,(req,out)->{
      now.set(SECONDS.toNanos(7));
      ((GovernedServingService)proxy.getProxy()).csvReceipt(PublishedDataTest.selector(),actor);
    });
    assertThat(timeouts).containsExactly(2);
  }

  @Test void aSecondScanCanStopEarlyWithARealContinuation()throws Exception{
    filter.doFilter(new MockHttpServletRequest("POST",OpenDataPreview.PATH),response,(req,out)->{
      now.set(SECONDS.toNanos(12));
      var window=AuthorizedPage.Window.start();
      assertThat(window.count(10)).isEqualTo(10);
      window.advance(10,false);
      now.addAndGet(SECONDS.toNanos(1));
      assertThat(window.count(10)).isZero();
      out.getOutputStream().write(1);
    });
    assertThat(response.getStatus()).isEqualTo(200);
    assertThat(response.getContentAsByteArray()).containsExactly(1);
  }

  @Test void preservesUpstreamDelayAndDoesNotTouchUnrelatedRequests()throws Exception{
    var req=new MockHttpServletRequest("POST",LotBulk.GROUPS);
    filter.doFilter(req,response,(request,out)->{
      var http=(HttpServletResponse)out;
      http.setHeader("Retry-After","2678400");
      http.setStatus(503);
    });
    assertThat(response.getHeader("Retry-After")).isEqualTo("2678400");
    filter.doFilter(new MockHttpServletRequest("GET",RuntimeLakeApi.PATH),response,(request,out)->{
      assertThat(out).isSameAs(response);
      assertThat(OwnerDeadline.current.get()).isNull();
    });
  }
}
