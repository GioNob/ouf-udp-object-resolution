package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.OpenDataTable.*;
import static it.comune.trieste.ouf.udp.OpenDataSignals.Signal.*;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;

class OpenDataRuleTest extends OpenDataFixture {
  @Test void disabledAndDefaults(){
    assertThat(CONFIG.enabled()).isTrue();
    assertThat(CONFIG.holdShare()).isEqualByComparingTo("0.20");
    assertThat(CONFIG.license().type()).endsWith("/A2_Attribution");
    for(var key:List.of("organization","ipa","public-base-url","offices.unit.email","enabled"))
      assertThat(config(Map.of(key,key.equals("enabled")?"false":"")).enabled()).isFalse();
    assertThat(config(Map.of("public-base-url","http://data.example")).enabled()).isFalse();
  }

  @Test void closedObjectsBoundsAndSafeErrors(){
    var valid=draft(TEXT);
    assertThat(rule(valid).columns()).hasSize(1);
    valid.fieldNames().forEachRemaining(name->{
      var copy=valid.deepCopy();
      copy.remove(name);
      assertThatIllegalArgumentException().isThrownBy(()->rule(copy));
    });
    for(String name:List.of("catalogo","ente","ufficio","x--y","1_2","x".repeat(81)))
      assertThatIllegalArgumentException().isThrownBy(()->rule(draft(TEXT).put("name",name)));
    var nested=draft(TEXT);
    ((ObjectNode)nested.at("/columns/0")).put("unexpected",TAX);
    var rows=draft(TEXT);
    for(int i=0;i<1001;i++)rows.withArray("rows").addObject().put("id",id(i).toString())
        .put("valueHash","sha256:"+"a".repeat(64)).put("publish",false);
    for(var bad:List.of(nested,rows,draft(),draft(TEXT,TEXT),draft(key("id")),draft(TEXT).put("extra",TAX),
        draft(TEXT).put("title","😀".repeat(201)),draft(TEXT).put("description","x".repeat(4001)),
        draft(TEXT).put("territorial","false"),draft(TEXT).put("office","unknown"),
        draft(TEXT).put("theme",OpenDataConfig.EU+"data-theme/UNKNOWN"))){
      assertThatThrownBy(()->rule(bad)).isInstanceOf(IllegalArgumentException.class)
          .hasMessageMatching("[A-Z_]+").hasNoCause();
    }
    assertThatIllegalArgumentException().isThrownBy(()->OpenDataRule.read(new byte[262145],CONFIG));
    var tax=draft(TEXT);
    accept(tax,TEXT,"TAX_CODE");
    assertThatIllegalArgumentException().isThrownBy(()->rule(tax)).withMessage("TAX_CODE_NOT_ACCEPTABLE");
  }

  @Test void insideTextAndChecksums(){
    var signals=new OpenDataSignals(CONFIG.national());
    assertThat(signals.detect("Titolare "+TAX)).contains(TAX_CODE);
    assertThat(signals.detect("scrivere a mario@ente.example, oggi")).contains(EMAIL);
    assertThat(signals.detect("conto IT60 X054 2811 1010 0000 0123 456 attivo")).contains(IBAN);
    assertThat(signals.detect("conto IT61X0542811101000000123456 errato")).doesNotContain(IBAN);
    assertThat(signals.detect("chiamare +39 333 1234567 oggi")).contains(PHONE);
    assertThat(signals.detect("AB 123 CD")).contains(PLATE);
    assertThat(signals.detect("RSSMRA80A01H501A")).doesNotContain(TAX_CODE);
    assertThat(signals.detect("protocollo 2026/123456")).doesNotContain(TAX_CODE);
    // Onboarding RowCsvAccessTest.signalsNeverReturnValues, plus boundaries of NAME.
    assertThat(signals.detect("Mario Rossi")).contains(NAME_SHAPE);
    assertThat(signals.detect("  Èlia D’Angelo  ")).contains(NAME_SHAPE);
    for(String v:List.of("Luce","Ombra","Aa Bb Cc Dd Ee Ff","A"+"a".repeat(125)+" Bb"))
      assertThat(signals.detect(v)).doesNotContain(NAME_SHAPE);
  }

  @Test void locationAndExpandedHeaders(){
    var p=draft(POSITION);
    var schema=table(Map.of(POSITION,new Field("geometry",true,null)));
    assertThatIllegalArgumentException().isThrownBy(()->new OpenDataFiles(CONFIG,rule(p),schema))
        .withMessage("LOCATION_NOT_ACCEPTED");
    accept(p,POSITION,"LOCATION");
    new OpenDataFiles(CONFIG,rule(p),schema);
    var collision=key("code_uri");
    assertThatIllegalArgumentException().isThrownBy(()->new OpenDataFiles(CONFIG,rule(draft(CODE,collision)),
        table(Map.of(CODE,CONTROLLED,collision,STRING))));
  }
}
