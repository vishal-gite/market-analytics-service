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
                                       UUID contractId, ChainCutAnalytics.Leg leg, String topic, UUID previousEvent,
                                       LiveIvHistory.Comparison ivHistory) {
        var summary = chain.payload();
        var revision = CutIdentity.id("contract-shadow-revision-v3", chain.revisionId(), contractId,
                ivHistory == null ? null : ivHistory.evidenceId());
        boolean eligible = leg != null && chain.eligibleForPointInTime();
        boolean removed = chain.expectedContracts() != null && !chain.expectedContracts().contains(contractId);
        String status = removed ? "WITHDRAWN_FROM_SCOPE" : eligible ? "ELIGIBLE"
                : chain.reasons() != null && chain.reasons().contains("AUTHORITATIVE_INVALIDATION") ? "INVALIDATED"
                : summary == null ? "UNAVAILABLE"
                : leg == null ? "MISSING_OBSERVATION" : "INELIGIBLE";
        return new ContractCutObservation(2, "CONTRACT_ANALYTICS", eventId(topic, revision),
                "CONTRACT_ANALYTICS/LIVE/" + contractId + "/" + chain.cutoffAt() + "/" + chain.knowledgeCut(),
                revision, chain.eventId(), chain.supersedesEventId(), chain.authority(), cut.underlying(),
                cut.exchange(), cut.segment(), cut.expiry(), chain.cutoffAt(), chain.knowledgeCut(),
                chain.calculatedAt(), chain.formulaVersion(), chain.calculationConfigHash(), chain.referenceSnapshotId(),
                eligible, chain.completeness(), chain.reasons(), summary == null ? null : summary.spotContext(),
                cut.carry(), leg, contractId, chain.revisionId(),
                previousEvent,
                chain.inputKnownAt(), chain.durablyAvailableAt(), chain.timeMode(), chain.topologyEpoch(), status, ivHistory);
    }

    private static UUID eventId(String topic, UUID revision) {
        return CutIdentity.id("contract-shadow-event-v2", topic, revision);
    }
}
