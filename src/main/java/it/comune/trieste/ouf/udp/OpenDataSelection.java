package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.OpenDataRule.*;
import static it.comune.trieste.ouf.udp.OpenDataTable.*;
import static it.comune.trieste.ouf.udp.OpenDataSignals.Signal;
import java.util.*;

final class OpenDataSelection {
  enum Part { FILE, HELD, OUT }
  record Linked(Key key,UUID object,Value value) {}
  /** @param values the cells of the row @param linked those of its linked objects again, each with its object */
  record Result(Part part,String valueHash,Set<Acceptance> signals,Map<Key,List<Value>> values,Set<Linked> linked,Set<Key> unread) {}
  final OpenDataRule rule;
  private final OpenDataTable table;
  private final OpenDataSignals detector;
  final Set<Key> chosen=new HashSet<>();
  final List<String> headers;
  final String objectPrefix;

  OpenDataSelection(OpenDataRule rule,OpenDataTable table,OpenDataConfig config){
    this(rule,table,config,rule.name());
  }
  OpenDataSelection(OpenDataRule rule,OpenDataTable table,OpenDataConfig config,String stableSlug){
    config.requireEnabled();
    this.rule=rule;
    this.table=table;
    detector=new OpenDataSignals(config.national());
    var names=new LinkedHashSet<>(Set.of("id"));
    objectPrefix=config.objectUrlEnabled()?config.publicBaseUrl()+"/"+stableSlug+"/oggetti/":null;
    if(objectPrefix!=null){
      require(slug(stableSlug));
      names.add("object_url");
      if(rule.columns().stream().anyMatch(c->"object_url".equals(c.header())))
        throw new IllegalArgumentException("OPEN_DATA_RESERVED_HEADER");
      require(rule.columns().stream().anyMatch(c->"record".equals(c.key().node())));
    }
    for(var column:rule.columns()){
      var key=column.key();
      var field=table.fields().get(key);
      if(field==null || !field.open())throw new IllegalArgumentException("COLUMN_NOT_OPEN");
      require(Objects.equals(column.term(),field.term()));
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

  List<String> distribution(UUID id,Result result,List<String> values){
    if(objectPrefix==null)return values;
    var cells=new ArrayList<String>(values.size()+1);
    cells.add(result!=null && result.part()==Part.FILE?objectPrefix+id:"");
    cells.addAll(values);
    return cells;
  }

  /**
   * What a person must be able to read to see a row in this part. A row in the file or left out says nothing beyond its
   * open values, the criterion and the choice of a person: whoever approves must see it, although every other column is
   * reserved by default. A row that waits may wait for a reserved value, so it needs them all.
   */
  Set<Key> inputs(Row row,Part part){
    var required=new HashSet<>(chosen);
    for(var criterion:rule.person().rowCriteria())required.add(criterion.key());
    if(part==Part.HELD){
      required.addAll(row.values().keySet());
      if(!row.localKeys().isEmpty())required.add(LOCAL_KEY);
    }
    return required;
  }

  /** The hash of a row binds its reserved values too, and a short one can be guessed. Bind only what this person reads. */
  String seen(Row row,Result result,Set<Key> allowed){
    if(row.localKeys().isEmpty() && allowed.containsAll(row.values().keySet()))return result.valueHash();
    var read=new TreeMap<String,Map<String,List<String>>>();
    row.values().forEach((key,cells)->{
      if(allowed.contains(key))read.computeIfAbsent(key.node(),k->new TreeMap<>())
          .put(key.iri(),cells.stream().map(OpenDataTable.Cell::source).sorted().toList());
    });
    return LotContract.hash(List.of("SEEN",row.id().toString(),read));
  }

  Result select(Row row){
    if(!table.fields().keySet().containsAll(row.values().keySet()))
      throw new IllegalArgumentException("COLUMNS_CHANGED");
    var ends=new HashSet<End>();
    row.links().forEach(link->ends.add(link.end()));
    var values=new HashMap<Key,List<Value>>();
    var shown=new HashMap<Key,List<Value>>();
    var linked=new LinkedHashSet<Linked>();
    var unread=new HashSet<Key>();
    var incomplete=new HashSet<Key>();
    var signals=new HashSet<Acceptance>();
    var raw=new TreeMap<String,Map<String,List<List<String>>>>();
    var inspect=new HashMap<Key,List<String>>();
    for(var item:row.values().entrySet()){
      var key=item.getKey();
      var field=table.fields().get(key);
      boolean own="record".equals(key.node());
      var recognized=new ArrayList<Value>();
      var leaving=new TreeMap<String,Value>();
      var originals=new ArrayList<List<String>>();
      for(var cell:item.getValue()){
        var value=recognized(field,cell);
        if(value==null)incomplete.add(key);
        else if(!recognized.contains(value))recognized.add(value);
        if(chosen.contains(key) && (own || ends.contains(new End(new LotOverview.Position(key.node(),0),cell.object())))){
          if(value!=null){
            leaving.put(value.identity(),value);
            if(!own)linked.add(new Linked(key,cell.object(),value));
          }else if(!ValueWhitespace.isEmpty(cell.source()))unread.add(key);
        }
        originals.add(List.of(cell.source(),value==null?"":value.identity()));
        if(value==null || !field.controlled()){
          var texts=inspect.computeIfAbsent(key,k->new ArrayList<>());
          texts.add(cell.source());
          if(value!=null && !cell.source().equals(value.text()))texts.add(value.text());
        }
      }
      values.put(key,recognized);
      if(chosen.contains(key))shown.put(key,List.copyOf(leaving.values()));
      originals.sort(Comparator.<List<String>,String>comparing(v->v.getFirst()).thenComparing(v->v.getLast()));
      raw.computeIfAbsent(key.node(),k->new TreeMap<>()).put(key.iri(),originals);
    }
    String hash=LotContract.hash(List.of(raw,row.localKeys()));
    for(var criterion:rule.person().rowCriteria()){
      var key=criterion.key();
      var entries=values.getOrDefault(key,List.of());
      if(entries.stream().anyMatch(v->criterion.out().contains(v.uri()))){
        // OUT is also a HUMAN preview page. Keep only the selected, open values there.
        return new Result(Part.OUT,hash,Set.of(),Map.copyOf(shown),Set.of(),Set.of());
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
    // A yes is for the values that the person saw. A no is for the row, until a person takes it back.
    Part part=choice!=null && !choice.publish()?Part.OUT
        :held && (choice==null || !hash.equals(choice.valueHash()))?Part.HELD:Part.FILE;
    return new Result(part,hash,Set.copyOf(signals),Map.copyOf(shown),linked,Set.copyOf(unread));
  }
}
