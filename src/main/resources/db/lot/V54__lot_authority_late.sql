-- Additive: the previous version keeps working on this schema.
-- A coherent permission that arrives expired only hides the data. The next accepted
-- decision of the same producer shows them again. Its sequence number stays free.
create table ouf_udp.lot_authority_late (
  producer text not null check(producer in ('ONBOARDING','AUTHORIZATION')),
  tenant_id text not null, source_id text not null, bundle_ref text not null,
  seen_at timestamptz not null default clock_timestamp(), primary key(tenant_id,source_id,bundle_ref,producer)
);

-- The previous version recorded the same fault for a late decision and for an incoherent one, without the cause.
-- NULL: cause unknown, it ends when both producers have delivered a newer coherent decision.
alter table ouf_udp.lot_authority_fault add column cause text check(cause='CONFLICT');

-- The previous version writes no cause and ignores a row already there. If that row has ended, the new
-- fault must hide the data again.
create function ouf_udp.renew_lot_authority_fault() returns trigger language plpgsql as $$
begin
  update ouf_udp.lot_authority_fault f set first_seen=clock_timestamp()
    where f.tenant_id=new.tenant_id and f.source_id=new.source_id and f.bundle_ref=new.bundle_ref and f.cause is null;
  return new;
end $$;
create trigger lot_authority_fault_renew before insert on ouf_udp.lot_authority_fault
  for each row when (new.cause is null) execute function ouf_udp.renew_lot_authority_fault();

create or replace function ouf_udp.fence_lot_authority() returns trigger language plpgsql as $$
begin
  perform pg_advisory_xact_lock(hashtextextended('api-source:'||
    jsonb_build_array(new.tenant_id,new.source_id)::text,0));
  if exists(select from ouf_udp.lot_authority_event e where e=new) then return null; end if;
  if exists(select from ouf_udp.lot_authority_event e where e.producer=new.producer
      and (e.event_id=new.event_id or (e.tenant_id,e.source_id,e.bundle_ref,e.seq)=
       (new.tenant_id,new.source_id,new.bundle_ref,new.seq))) then
    insert into ouf_udp.lot_authority_fault(tenant_id,source_id,bundle_ref,cause)
      values(new.tenant_id,new.source_id,new.bundle_ref,'CONFLICT')
      on conflict(tenant_id,source_id,bundle_ref) do update set cause='CONFLICT';
    return null;
  end if;
  return new;
end $$;

-- As V50, except for the two causes above.
create or replace view ouf_udp.lot_control_ready with (security_barrier=true) as
select a.attestation_ref,a.tenant_id,a.source_id,a.bundle_ref
from ouf_udp.lot_attestation a
cross join lateral (
  select count(*) as n,coalesce(max(source_seq),0) as last_seq,
         bool_or(bundle_ref=a.bundle_ref) as withdrawn
  from ouf_udp.lot_control w where w.kind='withdrawal'
    and w.tenant_id=a.tenant_id and w.source_id=a.source_id
) w
where not exists(select from ouf_udp.lot_v62 h where h.tenant_id=a.tenant_id and h.source_id=a.source_id
    and h.withdrawal_head>w.n)
  and w.n=w.last_seq and not coalesce(w.withdrawn,false)
  and not exists(select from ouf_udp.lot_stream_fault f where f.tenant_id=a.tenant_id and f.source_id=a.source_id)
  and not exists(select from ouf_udp.lot_authority_fault f where f.tenant_id=a.tenant_id
    and f.source_id=a.source_id and f.bundle_ref=a.bundle_ref
    and (f.cause='CONFLICT' or 2>(select count(distinct c.producer) from ouf_udp.lot_control c
      where c.kind='authority' and c.tenant_id=f.tenant_id and c.source_id=f.source_id and c.bundle_ref=f.bundle_ref
        and c.received_at>f.first_seen)))
  and not exists(select from ouf_udp.lot_authority_late l where l.tenant_id=a.tenant_id
    and l.source_id=a.source_id and l.bundle_ref=a.bundle_ref
    and not exists(select from ouf_udp.lot_control c where c.kind='authority' and c.producer=l.producer
      and c.tenant_id=l.tenant_id and c.source_id=l.source_id and c.bundle_ref=l.bundle_ref and c.received_at>l.seen_at))
  and 2=(select count(*) from (
    select e.producer from ouf_udp.lot_authority_event e
    left join ouf_udp.lot_control c on c.kind='authority' and c.producer=e.producer and c.event_id=e.event_id
      and c.tenant_id=e.tenant_id and c.source_id=e.source_id and c.bundle_ref=e.bundle_ref and c.authority_seq=e.seq
    left join ouf_udp.lot_v62 v on v.producer=c.producer and v.event_id=c.event_id and v.applies
      and v.body_hash=c.body_hash and v.authority_seq=c.authority_seq and v.authority_version=c.authority_version
      and v.version_id::text=a.capabilities->>'onboardingVersionId'
    where e.tenant_id=a.tenant_id and e.source_id=a.source_id and e.bundle_ref=a.bundle_ref
    group by e.producer having count(*)=max(e.seq) and count(v.event_id)=count(*)
      and max(c.withdrawal_head)<=w.n and bool_and(e.version=a.config_revision and not e.denied)
      and (array_agg(e.effective_at order by e.seq desc))[1]<=clock_timestamp()
      and (array_agg(e.fresh_until order by e.seq desc))[1]>clock_timestamp()
  ) streams);
