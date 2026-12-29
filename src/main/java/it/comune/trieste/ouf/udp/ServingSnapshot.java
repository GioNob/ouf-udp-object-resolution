package it.comune.trieste.ouf.udp;

import java.util.*;
import java.util.function.Supplier;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** Prepare first, release the snapshot and only then validate the evidence.
 * No nested connection is needed while holding the preparation connection. */
@Component
final class ServingSnapshot {
  private final TransactionTemplate prepare,fresh;
  ServingSnapshot(TransactionTemplate base){
    var manager=Objects.requireNonNull(base.getTransactionManager());
    prepare=new TransactionTemplate(manager);
    prepare.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
    prepare.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    prepare.setTimeout(10);
    fresh=new TransactionTemplate(manager);
    fresh.setReadOnly(true);
    fresh.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    fresh.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    fresh.setTimeout(10);
  }

  private static final ThreadLocal<Evidence> active=new ThreadLocal<>();
  private static final class Evidence {
    final Map<LotServing,Map<String,Version>> generations=new HashMap<>();
    final Map<LotServing,Set<Endpoint>> endpoints=new HashMap<>();
    final Set<LotServing> owners=new HashSet<>();
    final Set<Grant> grants=new LinkedHashSet<>();
    final List<Runnable> checks=new ArrayList<>();
  }
  private record Version(String model,String visibility){}
  private record Endpoint(String generation,UUID object){}
  private record Grant(ServingAuthorizationContext auth,String capability,String type,Object id,String label,
                       Map<String,String> scope){}

  static void granted(ServingAuthorizationContext auth,String capability,String type,Object id,String label,
                      Map<String,String> scope){
    var evidence=active.get();
    if(evidence!=null)evidence.grants.add(new Grant(auth,capability,type,id,label,Map.copyOf(scope)));
  }

  static void check(Runnable check){
    var evidence=active.get();
    if(evidence!=null)evidence.checks.add(check);
  }

  static void generation(LotServing lots,Map<String,Object> row){
    var evidence=active.get();
    if(evidence==null)return;
    String hash=(String)row.get("visible_hash");
    if(hash==null)throw LotServing.invisible();
    evidence.generations.computeIfAbsent(lots,key->new HashMap<>()).put(hash,
        new Version((String)row.get("_model"),(String)row.get("_visibility")));
    if(!"RETIRED".equals(row.get("status")))
      evidence.endpoints.computeIfAbsent(lots,key->new HashSet<>()).add(new Endpoint(hash,(UUID)row.get("urban_object_id")));
    if(LotServing.ownerRow(row))evidence.owners.add(lots);
  }

  static boolean preparing(){return active.get()!=null;}

  static boolean known(LotServing lots,Map<String,Object> row){
    var evidence=active.get();
    return evidence!=null && evidence.generations.containsKey(lots)
        && evidence.generations.get(lots).containsKey(row.get("visible_hash"));
  }

  static <T> T read(ServingSnapshot snapshots,ServingAuthorizationContext auth,boolean readOnly,Supplier<T> work){
    if(snapshots==null || active.get()!=null)return work.get();
    var evidence=new Evidence();
    var transaction=new TransactionTemplate(snapshots.prepare.getTransactionManager(),snapshots.prepare);
    transaction.setReadOnly(readOnly);
    T result=transaction.execute(status->{
      active.set(evidence);
      try{return work.get();}
      finally{active.remove();}
    });
    snapshots.fresh.executeWithoutResult(status->{
      for(var grant:evidence.grants)
        if(!grant.auth.permits(grant.capability,grant.type,grant.id,grant.label,grant.scope))throw LotServing.invisible();
      evidence.checks.forEach(Runnable::run);
      evidence.owners.forEach(lots->lots.requireReader(auth.tenantId()));
      evidence.generations.forEach((lots,expected)->{
        var actual=new HashMap<String,Version>();
        var ends=evidence.endpoints.getOrDefault(lots,Set.of());
        lots.db.sql("""
            with hidden as (
              select distinct h.visible_hash from unnest(cast(:versions as text[]),cast(:objects as uuid[])) u(version,id)
              join ouf_udp.lot_hidden h on h.visible_hash=u.version and h.urban_object_id=u.id)
            select g.visible_hash,case when m.bundle_ref is not null then coalesce(m.successor,'') end as model,v.state_hash
            from ouf_udp.lot_current g join ouf_udp.lot_candidate c on c.id=g.candidate_id
            left join ouf_udp.lot_model m on m.bundle_ref=c.bundle_ref
            left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
            where g.tenant_id=:tenant and g.visible_hash=any(:hashes)
              and not exists(select from hidden h where h.visible_hash=g.visible_hash)
            """).param("tenant",auth.tenantId()).param("hashes",expected.keySet().toArray(String[]::new))
            .param("versions",ends.stream().map(Endpoint::generation).toArray(String[]::new))
            .param("objects",ends.stream().map(Endpoint::object).toArray(UUID[]::new))
            .query(rs->{actual.put(rs.getString(1),new Version(rs.getString(2),rs.getString(3)));});
        if(!expected.equals(actual))throw LotServing.invisible();
      });
      if(auth!=null)auth.fresh();
    });
    return result;
  }
}
