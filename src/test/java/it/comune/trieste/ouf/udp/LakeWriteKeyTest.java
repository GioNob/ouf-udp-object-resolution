package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.server.ResponseStatusException;

class LakeWriteKeyTest {
  @Test void legacyHandoffMayContainDecimalValues(){
    var lake=mock(LakeLifecycleService.class);
    var intake=new HandoffIntakeService(null,LotContract.JSON,null,lake,null,true,1,"AUDIT","OPEN","tenant");
    var payload=java.util.Map.of("canonicalPayload",java.util.Map.of("height",new java.math.BigDecimal("1.23")));
    var identity=java.util.Map.of("sourceId","source","typeCode","road");
    var stop=new IllegalStateException("entered storage");
    when(lake.receive(any(),any(),any(),any(),any(),any(),any(),any(),any(),any(),any())).thenThrow(stop);
    assertThatThrownBy(()->org.springframework.test.util.ReflectionTestUtils.invokeMethod(intake,"storeRaw",
        payload,identity,LotContract.JSON.writeValueAsString(payload),"id")).isSameAs(stop);
  }

  @Test void reusingACanonicalManifestKeyForOtherBytesIsAConflict(){
    var bulk=new LotBulk(new FrozenContractValidator(LotContract.JSON));
    byte[] changed={1};
    var headers=new LotBulk.Headers("source","run",RuntimeLakeApi.hash(changed),"manifest:"+RuntimeLakeApi.hash(new byte[]{2}));
    assertThatThrownBy(()->bulk.manifest(changed,headers)).isInstanceOfSatisfying(LotBulk.Refused.class,
        error->assertThat(error.status).isEqualTo(409));
  }

  @Test void inconsistentTransportAndDocumentKeysCannotDispatch(){
    var auth=mock(RuntimeIntakeAuthorization.class);
    when(auth.require(any(),any(),any(),any())).thenReturn("tenant");
    var lake=mock(LakeLifecycleService.class);
    var api=new RuntimeLakeApi(auth,lake,1,"AUDIT","OPEN");
    var request=new MockHttpServletRequest();
    request.addHeader("Idempotency-Key","raw:other");
    var body=new RuntimeLakeApi.Write(UUID.randomUUID().toString(),"roads","road","row","RAW",
        "AQ==",RuntimeLakeApi.hash(new byte[]{1}),"raw:first");
    assertThatThrownBy(()->api.store(body,request)).isInstanceOfSatisfying(ResponseStatusException.class,
        e->assertThat(e.getStatusCode().value()).isEqualTo(409));
    verifyNoInteractions(lake);
  }
}
