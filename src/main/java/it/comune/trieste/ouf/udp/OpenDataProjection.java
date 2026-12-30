package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.OpenDataTable.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.channels.*;
import java.nio.file.*;
import java.security.*;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Spool the selected cells alongside the three distributions, under the same worker fence. */
final class OpenDataProjection implements AutoCloseable {
  private final FileChannel channel;
  private final MessageDigest digest;
  private final DataOutputStream out;
  private final String dataset;
  private final OpenDataSelection selection;
  private final OpenDataState state;
  private final OpenDataSource source;
  private final Set<String> external=new HashSet<>();
  private final Map<UUID,Boolean> verified=new HashMap<>();

  OpenDataProjection(OpenDataState state,OpenDataSource source,OpenDataSelection selection) throws IOException {
    this.dataset=state.origin()+"/"+selection.rule.name();
    this.state=state;
    this.source=source;
    this.selection=selection;
    var nodes=index(source.data().mapping().path("nodes"),"id");
    for(var key:selection.chosen){
      var node=nodes.get(key.node());
      if(node==null || !"record".equals(node.path("parent").asText()) || node.path("path").size()!=1)continue;
      var hop=node.at("/path/0");
      String iri=str(hop,"propertyIri");
      if("FORWARD".equals(hop.path("direction").textValue()) && source.visibility().open().links().contains(iri))
        external.add(iri);
    }
    if(!external.isEmpty() && !state.db.sql("select exists(select from ouf_udp.lot_link where visible_hash=:h)")
        .param("h",source.generation().visibleHash()).query(Boolean.class).single())external.clear();
    try{digest=MessageDigest.getInstance("SHA-256");}
    catch(NoSuchAlgorithmException unavailable){throw new IllegalStateException(unavailable);}
    Path path=Files.createTempFile(null,null);
    try{
      channel=FileChannel.open(path,StandardOpenOption.READ,StandardOpenOption.WRITE,StandardOpenOption.DELETE_ON_CLOSE);
    }catch(IOException unavailable){Files.deleteIfExists(path);throw unavailable;}
    out=new DataOutputStream(new BufferedOutputStream(new DigestOutputStream(Channels.newOutputStream(channel),digest)));
  }

  record LinkUrl(String relation,String url){}
  private boolean targetAllowed(String partition,UUID edition){
    if(!state.publishable(partition,edition))return false;
    var target=OpenDataSource.current(state.lots,partition,state.config.tenant());
    // D-198: following the address of another row must not reveal a reserved key.
    var fields=index(target.data().mapping().get("include"),"field");
    for(var group:target.data().mapping().path("groups"))if("INCLUDE".equals(group.path("action").asText()))
      for(var key:group.path("key")){
        var field=fields.get(key.asText());
        if(field==null || CsvLocalKey.technical(field)
            || !target.visibility().open().columns().contains(field.at("/target/propertyIri").asText()))return false;
      }
    return true;
  }

  private ObjectNode destinations(UUID root,Set<LinkUrl> links){
    var targets=JSON.createObjectNode();
    if(external.isEmpty())return targets;
    record Target(String relation,String slug,String partition,UUID edition,UUID id){}
    var candidates=state.db.sql("""
        select l.relation_iri,v.stable_slug,v.partition_id,v.edition_id,v.object_id
        from ouf_udp.lot_link l join ouf_udp.open_data_current_object v
          on v.object_generation=l.dependency_hash and v.object_id=l.target_object_id
        where l.visible_hash=:h and l.source_object_id=:root and l.relation_iri=any(:iris)
          and v.tenant_id=:tenant and v.object_origin=:origin
        order by l.relation_iri,v.stable_slug,v.object_id
        """).param("h",source.generation().visibleHash()).param("root",root).param("iris",external.toArray(String[]::new))
        .param("tenant",source.tenant()).param("origin",state.origin())
        .query((r,i)->new Target(r.getString(1),r.getString(2),r.getString(3),r.getObject(4,UUID.class),r.getObject(5,UUID.class))).list();
    for(var target:candidates)if(verified.computeIfAbsent(target.edition(),e->targetAllowed(target.partition(),e))){
      String url=state.origin()+"/"+target.slug()+"/oggetti/"+target.id();
      links.add(new LinkUrl(target.relation(),url));
      targets.putObject(url).put("edition",target.edition().toString()).put("id",target.id().toString());
    }
    return targets;
  }

  static ObjectNode document(String dataset,List<String> headers,List<String> cells,Collection<LinkUrl> links){
    var doc=JSON.createObjectNode().put("id",cells.get(0)).put("url",cells.get(1)).put("dataset",dataset);
    var fields=doc.putArray("fields");
    for(int i=2;i<headers.size();i++)fields.addObject().put("header",headers.get(i)).put("value",cells.get(i));
    var array=doc.putArray("links");
    links.stream().distinct().sorted(Comparator.comparing(LinkUrl::relation).thenComparing(LinkUrl::url))
        .forEach(link->array.addObject().put("relation",link.relation()).put("url",link.url()));
    return doc;
  }

  void add(Row row,OpenDataSelection.Result result,List<String> cells) throws IOException {
    var links=new HashSet<LinkUrl>();
    var dependencies=new TreeSet<UUID>();
    dependencies.add(row.id());
    var needed=new HashSet<End>();
    for(var value:result.linked())needed.add(new End(new LotOverview.Position(value.key().node(),0),value.object()));
    for(var link:row.links().reversed()){
      if(!needed.contains(link.end()))continue;
      needed.add(link.start());
      dependencies.add(link.to());
      if(link.teller()!=null)dependencies.add(link.teller());
      // A linked non-row has an RDF identity, but no public row address.
      if(link.row() && row.id().equals(link.from()) && !link.step().inverse())
        links.add(new LinkUrl(link.step().iri(),selection.objectPrefix+link.to()));
    }
    var targets=JSON.writeValueAsBytes(destinations(row.id(),links));
    var doc=document(dataset,selection.headers,cells,links);
    var bytes=JSON.writeValueAsBytes(doc);
    if(bytes.length>LotServing.PAGE_BYTES)throw new IllegalArgumentException(LotServing.ROW_TOO_LARGE);
    out.writeInt(bytes.length);
    out.write(bytes);
    out.writeInt(targets.length);
    out.write(targets);
    out.writeInt(dependencies.size());
    for(var id:dependencies){
      out.writeLong(id.getMostSignificantBits());
      out.writeLong(id.getLeastSignificantBits());
    }
  }

  String save(JdbcClient db,UUID edition,long count){
    try{
      out.flush();
      var in=new DataInputStream(new BufferedInputStream(Channels.newInputStream(channel.position(0))));
      db.sql("delete from ouf_udp.open_data_object where edition_id=:e").param("e",edition).update();
      for(long i=0;i<count;i++){
        var bytes=in.readNBytes(in.readInt());
        var id=UUID.fromString(str(decode(bytes),"id"));
        var targets=new String(in.readNBytes(in.readInt()),java.nio.charset.StandardCharsets.UTF_8);
        var dependencies=new UUID[in.readInt()];
        for(int n=0;n<dependencies.length;n++)dependencies[n]=new UUID(in.readLong(),in.readLong());
        db.sql("""
            insert into ouf_udp.open_data_object(edition_id,object_id,document,dependencies,targets)
            values(:e,:id,:doc,:deps,cast(:targets as jsonb))
            """).param("e",edition).param("id",id).param("doc",new String(bytes,java.nio.charset.StandardCharsets.UTF_8))
            .param("deps",dependencies).param("targets",targets).update();
      }
      if(in.read()!=-1)throw new IOException();
      return "sha256:"+HexFormat.of().formatHex(digest.digest());
    }catch(IOException unavailable){throw new UncheckedIOException(unavailable);}
  }

  @Override public void close() throws IOException {channel.close();}
}
