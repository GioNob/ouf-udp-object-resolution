package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

class PlanCountsTest {
  final JdbcClient db=mock();
  final JdbcClient.StatementSpec sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
  final JdbcClient.ResultQuerySpec result=mock();
  final IdentityGovernanceService service=new IdentityGovernanceService(db,LotContract.JSON,null);
  final UUID original=UUID.randomUUID();
  final List<UUID> successors=List.of(UUID.randomUUID(),UUID.randomUUID());
  final Map<String,String> allocations=Map.of("actual","UNRESOLVED","old","UNRESOLVED");

  PlanCountsTest(){
    when(db.sql(anyString())).thenReturn(sql);
    when(sql.query()).thenReturn(result);
    when(result.listOfRows()).thenReturn(Collections.nCopies(3,Map.of(
        "tenant_id","tenant","canonical_type","T","status","ACTIVE")));
    JdbcClient.MappedQuerySpec<String> bindings=mock();
    when(sql.query(String.class)).thenReturn(bindings);
    when(bindings.list()).thenReturn(List.of("actual"));
    JdbcClient.MappedQuerySpec<Long> edges=mock();
    when(sql.query(Long.class)).thenReturn(edges);
    when(edges.single()).thenReturn(0L);
  }

  @Test void splitCountsOnlyBindingsThatCanActuallyMove(){
    var impact=service.splitImpact(original,successors,allocations);
    assertThat(impact).containsEntry("bindings",1).containsEntry("unresolvedBindings",1L);
    verify(db).sql(contains("state='ACTIVE' order by 1"));
  }

  @Test void foreignSplitCannotReadCounts(){
    var other=new TrustedHumanContext("HUMAN","a","other",Set.of("urban.split.plan"),"d","c");
    assertThatThrownBy(()->service.planSplit(original,successors,allocations,other))
        .isInstanceOf(SecurityException.class);
    verify(sql,never()).query(String.class);
  }
}
