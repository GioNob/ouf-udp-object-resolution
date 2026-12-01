package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.ApiObservation.Outcome.*;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.OffsetDateTime;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ApiObservationRulesTest {
  private static final OffsetDateTime CUT = OffsetDateTime.parse("2026-11-29T08:00:00Z");
  private static final UUID BINDING = new UUID(0,1);
  private static final ApiObservation.State ACTIVE = new ApiObservation.State(8,null,2L,null,BINDING);
  private static final ApiObservation.State RETIRED_EVENT = new ApiObservation.State(8,"EVENT",2L,null,BINDING);
  private static final ApiObservation.State RETIRED_ABSENCE = new ApiObservation.State(8,"ABSENCE",2L,CUT,BINDING);

  private static ApiObservation observation(String kind,String operation,long revision,Long generation,OffsetDateTime observed) {
    return new ApiObservation(kind,"epoch","v1","a".repeat(64),operation,revision,generation,observed,
        generation==null?null:observed);
  }

  private static ApiObservation event(String operation,long revision) {
    return observation("EVENT",operation,revision,null,CUT);
  }

  @Test void r1FirstUpsertIsApplied() {
    assertThat(event("UPSERT",8).decide(null,false,false,false)).isEqualTo(APPLIED);
  }

  @Test void r2SameFingerprintIsADuplicate() {
    assertThat(event("UPSERT",8).decide(ACTIVE,true,false,true)).isEqualTo(DUPLICATE);
  }

  @Test void r3RepublishedHistoricalItemIsADuplicate() {
    assertThat(event("UPSERT",7).decide(ACTIVE,false,false,true)).isEqualTo(DUPLICATE_REPUBLISHED);
  }

  @Test void r4ConflictingHistoricalItemWinsOverRepublishAndOrdering() {
    assertThat(event("UPSERT",7).decide(ACTIVE,false,true,true)).isEqualTo(CONFLICT);
  }

  @Test void r5LowerRevisionIsSuperseded() {
    assertThat(event("UPSERT",7).decide(ACTIVE,false,false,false)).isEqualTo(SUPERSEDED);
  }

  @Test void r6HigherRevisionOfAnActiveObjectIsApplied() {
    assertThat(event("UPSERT",9).decide(ACTIVE,false,false,false)).isEqualTo(APPLIED);
  }

  @Test void r7HigherTombstoneRetiresAnActiveObject() {
    assertThat(event("TOMBSTONE",9).decide(ACTIVE,false,false,false)).isEqualTo(RETIRED);
  }

  @Test void r8HigherUpsertReactivatesAnExplicitlyRetiredObject() {
    assertThat(event("UPSERT",9).decide(RETIRED_EVENT,false,false,false)).isEqualTo(REACTIVATED);
  }

  @Test void r9EqualPresenceIsSeen() {
    var presence=observation("PRESENCE","UPSERT",8,3L,CUT);
    assertThat(presence.decide(ACTIVE,false,false,false)).isEqualTo(SEEN);
  }

  @Test void r10AbsenceRetiresTheActiveRevisionFromTheSnapshotBase() {
    var absence=observation("ABSENCE","TOMBSTONE",8,3L,CUT);
    assertThat(absence.decide(ACTIVE,false,false,false)).isEqualTo(RETIRED);
    assertThat(absence.decide(new ApiObservation.State(9,null,2L,null,BINDING),false,false,false)).isEqualTo(SUPERSEDED);
  }

  @Test void r11ValidatedPresenceNeedsLaterGenerationAndSufficientRevision() {
    var later=observation("PRESENCE","UPSERT",8,3L,CUT.plusDays(1));
    var older=observation("PRESENCE","UPSERT",7,3L,CUT.plusDays(1));
    var sameGeneration=observation("PRESENCE","UPSERT",9,2L,CUT);
    assertThat(later.decide(RETIRED_ABSENCE,false,false,false)).isEqualTo(REACTIVATED);
    assertThat(older.decide(RETIRED_ABSENCE,false,false,false)).isEqualTo(SUPERSEDED);
    assertThat(sameGeneration.decide(RETIRED_ABSENCE,false,false,false)).isEqualTo(SUPERSEDED);
  }

  @Test void r12EventMustBeStrictlyAfterTheAbsenceCut() {
    assertThat(event("UPSERT",9).decide(RETIRED_ABSENCE,false,false,false)).isEqualTo(SUPERSEDED);
    var later=observation("EVENT","UPSERT",9,null,CUT.plusNanos(1));
    assertThat(later.decide(RETIRED_ABSENCE,false,false,false)).isEqualTo(REACTIVATED);
  }

  @Test void r13OnlyANewTombstoneAdvancesTheRetiredRevision() {
    assertThat(event("TOMBSTONE",8).decide(RETIRED_EVENT,false,false,false)).isEqualTo(DUPLICATE);
    assertThat(event("TOMBSTONE",9).decide(RETIRED_EVENT,false,false,false)).isEqualTo(REVISION_ADVANCED);
    assertThat(event("TOMBSTONE",9).decide(RETIRED_EVENT,true,false,false)).isEqualTo(DUPLICATE);
  }

  @Test void r14FirstTombstoneKeepsARevisionFloorWithoutAnIdentity() {
    var snapshotDelete=observation("SNAPSHOT_DELETE","TOMBSTONE",8,2L,CUT);
    assertThat(snapshotDelete.decide(null,false,false,false)).isEqualTo(RETIRED);
    var floor=new ApiObservation.State(8,"SNAPSHOT_DELETE",2L,null,null);
    assertThat(event("UPSERT",7).decide(floor,false,false,false)).isEqualTo(SUPERSEDED);
    assertThat(event("UPSERT",9).decide(floor,false,false,false)).isEqualTo(APPLIED);
  }
}
