package com.qfae.ingestion.shadow;

import com.qfae.pricing.service.AlignedOptionValuation.Terms;
import com.qfae.pricing.service.PremiumAttribution.Shock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Private capture contract. Source references are observations, not upstream completeness certificates. */
record ChainCut(String epoch, UUID underlying, String exchange, String segment, Instant expiry,
                Instant marketCut, Instant knowledgeCut, Instant deadline, String generation,
                Carry carry, List<Shock> scenarios, QuantityEvidence quantityEvidence, CausalPrefix prefix,
                RevisionAuthority revisionAuthority) {
    enum RevisionAction { REPLACE, WITHDRAW }

    /** Statement from the privileged certified control path. It never represents a broker quote retraction. */
    record RevisionAuthority(UUID predecessorEvent, String evidenceId, Instant knownAt, RevisionAction action,
                             Boolean dependenciesOnly) {
        RevisionAuthority(UUID predecessorEvent, String evidenceId, Instant knownAt, RevisionAction action) {
            this(predecessorEvent, evidenceId, knownAt, action, null);
        }
        RevisionAuthority {
            Objects.requireNonNull(predecessorEvent);
            Objects.requireNonNull(knownAt);
            Objects.requireNonNull(action);
            if (evidenceId == null || !evidenceId.matches("[a-f0-9]{64}")) {
                throw new IllegalArgumentException("An immutable dependency evidence digest is required");
            }
        }
    }

    ChainCut(String epoch, UUID underlying, String exchange, String segment, Instant expiry,
             Instant marketCut, Instant knowledgeCut, Instant deadline, String generation, Carry carry,
             List<Shock> scenarios, QuantityEvidence quantityEvidence, CausalPrefix prefix) {
        this(epoch, underlying, exchange, segment, expiry, marketCut, knowledgeCut, deadline, generation,
                carry, scenarios, quantityEvidence, prefix, null);
    }
    ChainCut(String epoch, UUID underlying, String exchange, String segment, Instant expiry,
             Instant marketCut, Instant knowledgeCut, Instant deadline, String generation, Carry carry) {
        this(epoch, underlying, exchange, segment, expiry, marketCut, knowledgeCut, deadline, generation, carry,
                List.of(), null, null);
    }

    ChainCut {
        scenarios = scenarios == null ? List.of() : List.copyOf(scenarios);
        Objects.requireNonNull(underlying);
        Objects.requireNonNull(carry);
        if (epoch == null || !epoch.matches("[a-z0-9-]{1,24}") || !named(exchange) || !named(segment)
                || !named(generation) || expiry == null || marketCut == null || knowledgeCut == null || deadline == null
                || !marketCut.isBefore(expiry) || knowledgeCut.isBefore(marketCut) || deadline.isBefore(knowledgeCut)
                || Duration.between(marketCut, deadline).compareTo(Duration.ofMinutes(revisionAuthority == null ? 1 : 5)) > 0
                || revisionAuthority != null && revisionAuthority.knownAt().isAfter(knowledgeCut)
                || !carry.knownAndStarted(marketCut, knowledgeCut) || scenarios.size() > 8
                || quantityEvidence != null && !quantityEvidence.appliesAt(marketCut, knowledgeCut)
                || prefix != null && !prefix.knowledgeCut().equals(knowledgeCut)) {
            throw new IllegalArgumentException("Invalid chain cut");
        }
    }

    ChainCut withPrefix(CausalPrefix evidence) {
        return new ChainCut(epoch, underlying, exchange, segment, expiry, marketCut, knowledgeCut, deadline, generation,
                carry, scenarios, quantityEvidence, evidence, revisionAuthority);
    }

    record Automatic(UUID underlying, String exchange, String segment, Instant expiry, Carry carry,
                     QuantityEvidence quantityEvidence, int cadenceSeconds) {
        Automatic {
            if (underlying == null || !named(exchange) || !named(segment) || expiry == null || carry == null
                    || cadenceSeconds < 2 || cadenceSeconds > 30) {
                throw new IllegalArgumentException("Invalid automatic cohort policy");
            }
        }

        ChainCut at(String epoch, String generation, Instant cut) {
            return new ChainCut(epoch, underlying, exchange, segment, expiry, cut, cut, cut.plusSeconds(25),
                    generation, carry, List.of(), quantityEvidence, null);
        }
    }

    UUID id() {
        if (revisionAuthority != null) {
            return CutIdentity.id("chain-authority-request-v1", epoch, scope(), marketCut, knowledgeCut,
                    generation, carry, scenarios, quantityEvidence, revisionAuthority);
        }
        return CutIdentity.id("chain-cut-request-v2", epoch, underlying, exchange, segment, expiry,
                marketCut, knowledgeCut, deadline, generation, carry, scenarios, quantityEvidence);
    }

    String scope() {
        return underlying + "/" + exchange + "/" + segment + "/" + expiry;
    }

    record Carry(double rate, double yield, String rateRef, String yieldRef, Instant effectiveFrom,
                 Instant effectiveTo, Instant knownAt, String ivHistoryReference) {
        Carry(double rate, double yield, String rateRef, String yieldRef, Instant effectiveFrom,
              Instant effectiveTo, Instant knownAt) {
            this(rate, yield, rateRef, yieldRef, effectiveFrom, effectiveTo, knownAt, null);
        }

        boolean appliesAt(Instant market, Instant knowledge) {
            return knownAndStarted(market, knowledge) && market.isBefore(effectiveTo);
        }

        boolean knownAndStarted(Instant market, Instant knowledge) {
            return Double.isFinite(rate) && Double.isFinite(yield) && named(rateRef) && named(yieldRef)
                    && effectiveFrom != null && effectiveTo != null && knownAt != null
                    && effectiveFrom.isBefore(effectiveTo) && !market.isBefore(effectiveFrom) && !knowledge.isBefore(knownAt);
        }

        Terms terms(ChainCut cut, CanonicalObservation.Binding binding) {
            return new Terms(binding.canonicalId(), binding.specVersion(), cut.generation(), cut.expiry(),
                    knownAt, rate, yield, rateRef, yieldRef);
        }
    }

    enum QuantityUnit { CONTRACTS, UNDERLYING_UNITS }

    record QuantityEvidence(String provider, String specVersion, String reference, QuantityUnit unit,
                            Instant effectiveFrom, Instant effectiveTo, Instant knownAt) {
        boolean appliesAt(Instant market, Instant knowledge) {
            return named(provider) && named(specVersion) && named(reference) && unit != null
                    && effectiveFrom != null && effectiveTo != null && knownAt != null
                    && !market.isBefore(effectiveFrom) && market.isBefore(effectiveTo) && !knowledge.isBefore(knownAt);
        }

        Integer verifiedMultiplier(CanonicalObservation.Binding binding) {
            if (!provider.equals(binding.provider()) || !specVersion.equals(binding.specVersion())) return null;
            return unit == QuantityUnit.UNDERLYING_UNITS ? Integer.valueOf(1) : binding.lotSize();
        }
    }

    record Capture(ChainCut cut, String route, List<String> requiredRoutes, List<UUID> expectedContracts,
                   List<CanonicalObservation> options, CanonicalObservation spot,
                   List<CanonicalObservation> futures, List<CanonicalObservation> baselines, long observedShardPrefix,
                   int expectedCalls) {
        Capture {
            requiredRoutes = List.copyOf(requiredRoutes);
            expectedContracts = List.copyOf(expectedContracts);
            options = List.copyOf(options);
            futures = List.copyOf(futures);
            baselines = List.copyOf(baselines);
        }
    }

    private static boolean named(String value) {
        return value != null && value.matches("[A-Za-z0-9_./:-]{1,128}");
    }
}
