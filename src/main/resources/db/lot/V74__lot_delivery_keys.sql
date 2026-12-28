-- The idempotency key of an element is its handoff, or the occurrence it comes from: the primary key and lot_occurrence
-- already make it unique. Two more unique indexes on random values cost more at every load, because their pages are spread
-- over everything ever received. A receipt is a random number of this service, and nobody looks a delivery up by it.
-- The rows already there are not read here: "alter table ... validate constraint lot_delivery_key" can be run at any time.
alter table ouf_udp.lot_delivery
  add constraint lot_delivery_key
    check (idempotency_key in (handoff_id,'handoff:'||substr(occurrence_key,8))) not valid,
  drop constraint lot_delivery_receipt_key;
drop index ouf_udp.lot_idempotency;
