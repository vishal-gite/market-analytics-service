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
                              ChainCutAnalytics.Input spot, ChainCut.Carry carry, ChainCutAnalytics.Leg contract) {
    static ContractCutObservation from(ChainCutAnalytics.Envelope chain, ChainCut.Carry carry,
                                       ChainCutAnalytics.Leg leg, String topic) {
        var summary = chain.payload();
        var revision = CutIdentity.id("contract-shadow-revision-v2", chain.revisionId(), leg.contract());
        return new ContractCutObservation(2, "CONTRACT_ANALYTICS", CutIdentity.id("contract-shadow-event-v2", topic, revision),
                "CONTRACT_ANALYTICS/LIVE/" + leg.contract() + "/" + chain.cutoffAt() + "/" + chain.knowledgeCut(),
                revision, chain.eventId(), chain.supersedesEventId(), chain.authority(), summary.underlying(),
                summary.exchange(), summary.segment(), summary.expiry(), chain.cutoffAt(), chain.knowledgeCut(),
                chain.calculatedAt(), chain.formulaVersion(), chain.calculationConfigHash(), chain.referenceSnapshotId(),
                chain.eligibleForPointInTime(), chain.completeness(), chain.reasons(), summary.spotContext(), carry, leg);
    }
}
