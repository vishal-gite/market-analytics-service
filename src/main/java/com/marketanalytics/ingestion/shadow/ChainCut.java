package com.marketanalytics.ingestion.shadow;

import com.marketanalytics.pricing.service.AlignedOptionValuation.Terms;
import com.marketanalytics.pricing.service.PremiumAttribution.Shock;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Private capture contract. Source references are observations, not upstream completeness certificates. */
record ChainCut(String epoch, UUID underlying, String exchange, String segment, Instant expiry,
                Instant marketCut, Instant knowledgeCut, Instant deadline, String generation,
                Carry carry, List<Shock> scenarios, QuantityEvidence quantityEvidence) {
    ChainCut(String epoch, UUID underlying, String exchange, String segment, Instant expiry,
             Instant marketCut, Instant knowledgeCut, Instant deadline, String generation, Carry carry) {
        this(epoch, underlying, exchange, segment, expiry, marketCut, knowledgeCut, deadline, generation, carry,
                List.of(), null);
    }

    ChainCut {
        scenarios = scenarios == null ? List.of() : List.copyOf(scenarios);
        Objects.requireNonNull(underlying);
        Objects.requireNonNull(carry);
        if (epoch == null || !epoch.matches("[a-z0-9-]{1,24}") || !named(exchange) || !named(segment)
                || !named(generation) || expiry == null || marketCut == null || knowledgeCut == null || deadline == null
                || !marketCut.isBefore(expiry) || knowledgeCut.isBefore(marketCut) || deadline.isBefore(knowledgeCut)
                || Duration.between(marketCut, deadline).compareTo(Duration.ofMinutes(1)) > 0
                || !carry.appliesAt(marketCut, knowledgeCut) || scenarios.size() > 8
                || quantityEvidence != null && !quantityEvidence.appliesAt(marketCut, knowledgeCut)) {
            throw new IllegalArgumentException("Invalid chain cut");
        }
    }

    UUID id() {
        return UUID.nameUUIDFromBytes(toString().getBytes(StandardCharsets.UTF_8));
    }

    String scope() {
        return underlying + "/" + exchange + "/" + segment + "/" + expiry;
    }

    record Carry(double rate, double yield, String rateRef, String yieldRef, Instant effectiveFrom,
                 Instant effectiveTo, Instant knownAt) {
        boolean appliesAt(Instant market, Instant knowledge) {
            return Double.isFinite(rate) && Double.isFinite(yield) && named(rateRef) && named(yieldRef)
                    && effectiveFrom != null && effectiveTo != null && knownAt != null
                    && !market.isBefore(effectiveFrom) && market.isBefore(effectiveTo) && !knowledge.isBefore(knownAt);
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
                   List<CanonicalObservation> futures, List<CanonicalObservation> baselines, long observedShardPrefix) {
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
