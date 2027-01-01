"""Verify the required cases in their normal PostgreSQL Surefire shards."""
import sys
from pathlib import Path
from xml.etree import ElementTree

from surefire_shards import shards


required = {
    "CsvOwnerBoundaryTest": {"referenceRoutesWithOnlyTheCompiledServiceGrant", "pointReadConflictIsNotAnAuthorityDenial"},
    "ReferenceKeysTest": {"frozenRequestAndPage", "opaqueCursorIsScopedToAuthorizedSnapshotAndExpires",
                          "orderedContextAndLexicalIdentity", "noTechnicalOrIncompleteIdentity",
                          "unrelatedMaterialPropertyCannotBecomeAnInstalledKey", "noPartialPostingsWithoutAliases",
                          "readersAreAppliedOnBothSidesWithoutReplacingEvidence", "onlyTheApprovedKeySurvivesEqualPropertyLists"},
    "ReferenceKeysPostgresTest": {"visibleHiddenAbsentAndCompatibleReplacement", "lateSecondListAndRevocation",
                                  "oneHundredOrdersConverge", "interruptedIndexResumesAcrossTheReportingThreshold",
                                  "replacementOfTheSelectedKeyBeforeDeliveryIsRefused", "revokeWhileWaitingDoesNotRestart",
                                  "exhaustedRowsResumeWithoutRenewalAndRespectRetryAfter", "crossingReportingTimeDoesNotCancelAValidLease",
                                  "timeThresholdKeepsOneIncidentAndTheServerFloor", "staleWorkerCannotPublishAfterRevocation",
                                  "withdrawnSemanticRevisionSuspendsBothDirections"},
    "ReferenceIngressTest": {"approvedEventHasPrivateIngress", "frozenDocumentsAndOriginalEvidence",
                             "closedGrammarAndBounds", "translationUsesPinnedDefinitionAndDoesNotSplitOversize",
                             "frozenGroupRejectsChangedCandidatesAndForeignOptions", "onlyDecisionAndHistoricalOverrideEvidenceCanBeApplied",
                             "signedBindingAndExpiry", "onlyDefinitiveHoldsRequireReview", "disabledAndUnavailable",
                             "partialEvidenceCannotMakeAUniqueMatch"},
    "LotRuntimeTest": {"profiledPostingsUseCurrentProjectionAndCheckBothDirections",
                       "referencePublicationLateRuleAndDecisionShareOneVisibleGeneration",
                       "concurrentInstallationFencesLateWorkerAndResumesWithoutReplayingCommittedPages"},
    "CsvDifferencesTest": {"serviceAloneCannotReadEvenAnExistingPage", "signedPageAndCurrentVisibility",
                           "selectorIsClosedAndTransientStatusAlwaysWaits"},
    "OpenDataObjectTest": {"csvMatchesContractBytes", "previewAndObjectAreTheSameProjection",
                           "routeChecksHeadAndNeverReturnsCachedContent",
                           "onlyPublishableRowsReceiveUrlsAndOversizeIsNeverTruncated"},
    "LotCsvVersionTest": {"immutableMessagesAndDeniedReplay", "contractSequence"},
    "LotCsvVersionScaleTest": {"governedReferencesResumeAndDecideAtomically", "frozenReferencePagesRecheckVisibility",
                               "differencesRecheckBaseAndIsolateReaders",
                               "stableObjectSurvivesReplacementAndRenameUntilStop"},
    "MigrationLayoutTest": {"baseEndsAt48AndAllLaterVersionsBelongToLot"},
}
selected = set(sys.argv[1].split(","))
inventory = {name for part in shards(Path("src/test/java")) for name in part}
for test, expected in required.items():
    name = "it.comune.trieste.ouf.udp." + test
    if name not in inventory:
        raise SystemExit(f"Missing test class {name}")
    if name not in selected:
        continue
    report = Path("target/surefire-reports", f"TEST-{name}.xml")
    cases = ElementTree.parse(report).findall("testcase")
    passed = {case.get("name") for case in cases
              if all(case.find(status) is None for status in ("skipped", "failure", "error"))}
    if expected - passed:
        raise SystemExit(f"{name} missing or not passed: {sorted(expected - passed)}")
