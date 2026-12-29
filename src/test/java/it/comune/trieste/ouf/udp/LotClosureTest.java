package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

import java.sql.ResultSet;
import java.util.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.*;

class LotClosureTest {
  @ParameterizedTest @ValueSource(booleans={false,true})
  void receiptCarriesOnlyTheAgreedFields(boolean partial){
    var ref=UUID.fromString("10000000-0000-4000-8000-000000000001");
    var refusal=new LotGroupIntake.Rejected("20000000-0000-4000-8000-000000000001",77,"private","UDP_ELEMENT_INVALID");
    var response=LotGroupIntake.groupReceipt(ref,hash("group"),partial?999:1000,partial?List.of(refusal):List.of());
    var expected=JSON.createObjectNode().put("receiptRef",ref.toString()).put("itemsHash",hash("group"))
        .put("received",partial?999:1000).put("duplicate",false);
    var rejected=expected.putArray("rejected");
    if(partial){
      expected.put("rejectionPolicy","ouf.lot-quarantine.v1");
      rejected.addObject().put("handoffId",refusal.handoff()).put("row",77L).put("code","UDP_ELEMENT_INVALID");
    }
    assertEquals(expected,response);
    assertEquals(1000,response.get("received").asInt()+response.get("rejected").size());
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void manifestIncludesTheRefusal(boolean tampered) throws Exception {
    var manifest=java.util.stream.IntStream.range(1000,2000)
        .mapToObj(i->JSON.createObjectNode().put("handoffId",Integer.toString(i))).toList();
    var good=manifest.subList(1,manifest.size());
    var outcome=JSON.createObjectNode().put("handoffCount",1000).put("represented",1000)
        .put("handoffsHash",hash(tampered?good:manifest));
    var db=mock(JdbcClient.class);
    var query=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(anyString())).thenReturn(query);
    var result=mock(JdbcClient.ResultQuerySpec.class);
    when(query.query()).thenReturn(result);
    when(result.singleRow()).thenReturn(Map.of("tenant_id","t","source_id","s"),Map.of(),
        Map.of("received",999L,"rejected",1L,"quarantined",1L,"bytes",10L));
    var locked=mock(JdbcClient.MappedQuerySpec.class);
    when(query.query(Boolean.class)).thenReturn(locked);
    when(locked.single()).thenReturn(true);
    var text=mock(JdbcClient.MappedQuerySpec.class);
    when(query.query(String.class)).thenReturn(text);
    when(text.optional()).thenReturn(Optional.of("id"),Optional.of(outcome.toString()));
    var stream=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(contains("select item::text"))).thenAnswer(call->{
      boolean both=call.<String>getArgument(0).contains("lot_rejection");
      doAnswer(read->{
        var rs=mock(ResultSet.class);
        var items=(both?manifest:good).iterator();
        when(rs.getString(1)).thenAnswer(row->items.next().toString());
        for(int i=0;i<(both?manifest:good).size();i++)read.<RowCallbackHandler>getArgument(0).processRow(rs);
        return null;
      }).when(stream).query(any(RowCallbackHandler.class));
      return stream;
    });
    var tx=mock(TransactionTemplate.class);
    when(tx.execute(any())).thenAnswer(call->call.<TransactionCallback<?>>getArgument(0).doInTransaction(null));
    new LotClosure(db,tx).close("id");
    verify(query).param("n",999L);
    verify(query).param("rejected",1L);
    verify(query).param("rows",1L);
    verify(query).param("state",tampered?"HELD":"READY");
    verify(query).param("reason",tampered?"MANIFEST_MISMATCH":null,java.sql.Types.VARCHAR);
  }
}
