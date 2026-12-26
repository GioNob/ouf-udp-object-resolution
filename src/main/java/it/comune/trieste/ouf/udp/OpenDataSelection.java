package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.OpenDataRule.*;
import static it.comune.trieste.ouf.udp.OpenDataTable.*;
import static it.comune.trieste.ouf.udp.OpenDataSignals.Signal;
import java.util.*;

final class OpenDataSelection {
  enum Part { FILE, HELD, OUT }
  record Result(Part part,String valueHash,Set<Acceptance> signals,Map<Key,List<Value>> values,Set<Key> unread) {}
  private final OpenDataRule rule;
  private final OpenDataTable table;
  private final OpenDataSignals detector;
  private final Set<Key> chosen=new HashSet<>();
  final List<String> headers;

  OpenDataSelection(OpenDataRule rule,OpenDataTable table,OpenDataConfig config){
    config.requireEnabled();
    this.rule=rule;
    this.table=table;
    detector=new OpenDataSignals(config.national());
    var names=new LinkedHashSet<>(Set.of("id"));
    for(var column:rule.columns()){
      var key=column.key();
      var field=table.fields().get(key);
      if(field==null || !field.open())throw new IllegalArgumentException("COLUMN_NOT_OPEN");
      if("geometry".equals(field.type()) && !rule.accepted().contains(new Acceptance(key,Signal.LOCATION)))
        throw new IllegalArgumentException("LOCATION_NOT_ACCEPTED");
      chosen.add(key);
      require(names.add(column.header()));
      if(field.controlled())require(names.add(column.header()+"_uri") && names.add(column.header()+"_fino_al"));
    }
    headers=List.copyOf(names);
    for(var a:rule.accepted())require(table.fields().containsKey(a.key()));
    for(var c:rule.person().rowCriteria()){
      var field=table.fields().get(c.key());
      require(field!=null && field.controlled());
      for(var group:List.of(c.out(),c.known()))
        for(var uri:group)require(field.vocabulary().lookup(uri)!=null);
    }
  }

  Result select(Row row){
    if(!table.fields().keySet().containsAll(row.values().keySet()))
      throw new IllegalArgumentException("COLUMNS_CHANGED");
    var values=new HashMap<Key,List<Value>>();
    var unread=new HashSet<Key>();
    var incomplete=new HashSet<Key>();
    var signals=new HashSet<Acceptance>();
    var raw=new TreeMap<String,Map<String,List<List<String>>>>();
    var inspect=new HashMap<Key,List<String>>();
    for(var item:row.values().entrySet()){
      var key=item.getKey();
      var field=table.fields().get(key);
      var recognized=new ArrayList<Value>();
      var originals=new ArrayList<List<String>>();
      for(var cell:item.getValue()){
        var value=recognized(field,cell);
        if(value==null)incomplete.add(key);
        else if(!recognized.contains(value))recognized.add(value);
        if(value==null && !ValueWhitespace.isEmpty(cell.source()))unread.add(key);
        originals.add(List.of(cell.source(),value==null?"":value.identity()));
        if(value==null || !field.controlled()){
          var texts=inspect.computeIfAbsent(key,k->new ArrayList<>());
          texts.add(cell.source());
          if(value!=null && !cell.source().equals(value.text()))texts.add(value.text());
        }
      }
      recognized.sort(Comparator.comparing(Value::identity));
      values.put(key,List.copyOf(recognized));
      originals.sort(Comparator.<List<String>,String>comparing(v->v.getFirst()).thenComparing(v->v.getLast()));
      raw.computeIfAbsent(key.node(),k->new TreeMap<>()).put(key.iri(),originals);
    }
    String hash=LotContract.hash(List.of(raw,row.localKeys()));
    for(var criterion:rule.person().rowCriteria()){
      var key=criterion.key();
      var entries=values.getOrDefault(key,List.of());
      if(entries.stream().anyMatch(v->criterion.out().contains(v.uri()))){
        // OUT is also a HUMAN preview page. Keep only the selected, open values there.
        values.keySet().retainAll(chosen);
        return new Result(Part.OUT,hash,Set.of(),Map.copyOf(values),Set.of());
      }
      if(entries.isEmpty() || incomplete.contains(key)
          || entries.stream().anyMatch(v->!criterion.known().contains(v.uri())))
        signals.add(new Acceptance(key,Signal.NEW_VALUE));
    }
    inspect.put(LOCAL_KEY,List.copyOf(row.localKeys().values()));
    inspect.forEach((key,texts)->{
      for(var text:texts)for(var signal:detector.detect(text))
        if(signal!=Signal.FORMULA || chosen.contains(key))signals.add(new Acceptance(key,signal));
    });
    boolean held=signals.stream().anyMatch(a->a.signal()==Signal.NEW_VALUE || !rule.accepted().contains(a));
    var choice=rule.rows().get(row.id());
    Part part=choice!=null && hash.equals(choice.valueHash())?(choice.publish()?Part.FILE:Part.OUT)
        :held?Part.HELD:Part.FILE;
    values.keySet().retainAll(chosen);
    unread.retainAll(chosen);
    return new Result(part,hash,Set.copyOf(signals),Map.copyOf(values),Set.copyOf(unread));
  }
}
