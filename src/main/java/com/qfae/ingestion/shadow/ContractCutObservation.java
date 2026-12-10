package com.qfae.ingestion.shadow;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Private per-option projection of a published chain revision, with no second valuation. */
record ContractCutObservation(int schemaVersion, String eventType, UUID eventId, String logicalKey, UUID revisionId,
                              UUID chainEventId, UUID supersedesChainEventId, String authority,
                              UUID underlying, String exchange, String segment, Instant expiry,
                              Instant marketCut, Instant knowledgeCut, Instant calculatedAt,
                              String formulaVersion, String calculationConfigHash, String referenceSnapshotId,
                              boolean eligibleForPointInTime, String chainCompleteness, List<String> chainReasons,
                              ChainCutAnalytics.Input spot, ChainCut.Carry carry, ChainCutAnalytics.Leg contract,
                              UUID contractId, UUID chainRevisionId, UUID supersedesContractEventId,
                              Instant inputKnownAt, Instant durablyAvailableAt, String timeMode, String topologyEpoch,
                              String status, LiveIvHistory.Comparison ivHistory) {
    static ContractCutObservation from(ChainCutAnalytics.Envelope chain, ChainCut cut,
                                       UUID contractId, ChainCutAnalytics.Leg leg, String topic, UUID previousRevision,
                                       LiveIvHistory.Comparison ivHistory) {
        var summary = chain.payload();
        var revision = revision(chain.revisionId(), contractId);
        boolean eligible = leg != null && chain.eligibleForPointInTime();
        String status = eligible ? "ELIGIBLE" : summary == null ? "UNAVAILABLE"
                : leg == null ? "MISSING_OBSERVATION" : "INELIGIBLE";
        return new ContractCutObservation(2, "CONTRACT_ANALYTICS", eventId(topic, revision),
                "CONTRACT_ANALYTICS/LIVE/" + contractId + "/" + chain.cutoffAt() + "/" + chain.knowledgeCut(),
                revision, chain.eventId(), chain.supersedesEventId(), chain.authority(), cut.underlying(),
                cut.exchange(), cut.segment(), cut.expiry(), chain.cutoffAt(), chain.knowledgeCut(),
                chain.calculatedAt(), chain.formulaVersion(), chain.calculationConfigHash(), chain.referenceSnapshotId(),
                eligible, chain.completeness(), chain.reasons(), summary == null ? null : summary.spotContext(),
                cut.carry(), leg, contractId, chain.revisionId(),
                previousRevision == null ? null : eventId(topic, revision(previousRevision, contractId)),
                chain.inputKnownAt(), chain.durablyAvailableAt(), chain.timeMode(), chain.topologyEpoch(), status, ivHistory);
    }

    private static UUID revision(UUID chainRevision, UUID contractId) {
        return CutIdentity.id("contract-shadow-revision-v2", chainRevision, contractId);
    }

    private static UUID eventId(String topic, UUID revision) {
        return CutIdentity.id("contract-shadow-event-v2", topic, revision);
    }
}
