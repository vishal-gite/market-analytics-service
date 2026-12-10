package com.marketanalytics.volatility.termstructure;

import com.marketanalytics.volatility.model.VolatilitySurface;
import com.marketanalytics.volatility.model.VolatilityTermStructure;
import com.marketanalytics.volatility.model.VolatilityTermStructure.ExpiryTermNode;
import com.marketanalytics.volatility.model.VolatilityTermStructure.TermStructureShape;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;

/**
 * Builds the multi-expiry VolatilityTermStructure [IV_E1, IV_E2, IV_E3, ...] for an underlying.
 * Preserves time-to-expiry, chain liquidity coverage, and missing expiry counts.
 */
@Component
public class VolatilityTermStructureBuilder {

    private static final double FLAT_SLOPE_TOLERANCE = 0.0025; // 25 vol bps

    public VolatilityTermStructure buildTermStructure(
            String underlyingSymbol,
            BigDecimal spotPrice,
            List<LocalDate> allListedExpiries,
            Collection<VolatilitySurface> availableSurfaces,
            Instant marketAsOfTimestamp
    ) {
        List<ExpiryTermNode> validNodes = new ArrayList<>();
        List<String> flags = new ArrayList<>();

        if (availableSurfaces != null) {
            List<VolatilitySurface> sortedSurfaces = availableSurfaces.stream()
                    .filter(s -> s != null && underlyingSymbol.equalsIgnoreCase(s.underlyingSymbol()))
                    .sorted(Comparator.comparing(VolatilitySurface::expiryDate))
                    .toList();

            for (VolatilitySurface surface : sortedSurfaces) {
                Double effectiveAtmIv = surface.forwardInterpolatedAtmIv() != null
                        ? surface.forwardInterpolatedAtmIv()
                        : surface.atmCompositeIv();
                if (effectiveAtmIv == null || effectiveAtmIv <= 0.0) {
                    flags.add("MISSING_ATM_IV_FOR_EXPIRY:" + surface.expiryDate());
                    continue;
                }

                double tYears = surface.timeToExpiryYears();
                double tDays = tYears * 365.0;

                validNodes.add(new ExpiryTermNode(
                        surface.expiryDate(),
                        tYears,
                        tDays,
                        surface.atmStrikePrice(),
                        surface.atmCompositeIv(),
                        effectiveAtmIv,
                        surface.surfaceCoverageRatio()
                ));
            }
        }

        int totalListed = (allListedExpiries != null && !allListedExpiries.isEmpty())
                ? allListedExpiries.size()
                : validNodes.size();
        int validCount = validNodes.size();
        int missingCount = Math.max(0, totalListed - validCount);

        if (missingCount > 0) {
            flags.add("MISSING_EXPIRIES_IN_TERM_STRUCTURE:" + missingCount);
        }

        Double frontToNextSpread = null;
        Double frontToFarSpread = null;
        Double annualizedSlope = null;
        Double normalizedSpread = null;
        TermStructureShape shape = TermStructureShape.INSUFFICIENT_EXPIRIES;

        if (validNodes.size() >= 2) {
            ExpiryTermNode front = validNodes.getFirst();
            ExpiryTermNode next = validNodes.get(1);
            ExpiryTermNode far = validNodes.getLast();

            double ivFront = front.forwardInterpolatedAtmIv();
            double ivNext = next.forwardInterpolatedAtmIv();
            double ivFar = far.forwardInterpolatedAtmIv();

            frontToNextSpread = ivNext - ivFront;
            frontToFarSpread = ivFar - ivFront;
            if (ivFront > 0.0) {
                normalizedSpread = frontToNextSpread / ivFront;
            }

            double dtYears = far.timeToExpiryYears() - front.timeToExpiryYears();
            if (dtYears > 1e-5) {
                annualizedSlope = frontToFarSpread / dtYears;
            }

            shape = classifyTermStructureShape(validNodes, frontToNextSpread, frontToFarSpread);
        }

        Instant effectiveAsOf = marketAsOfTimestamp != null ? marketAsOfTimestamp : Instant.now();

        return new VolatilityTermStructure(
                underlyingSymbol,
                spotPrice,
                validNodes,
                frontToNextSpread,
                frontToFarSpread,
                annualizedSlope,
                normalizedSpread,
                shape,
                totalListed,
                validCount,
                missingCount,
                effectiveAsOf,
                Instant.now(),
                flags
        );
    }

    private TermStructureShape classifyTermStructureShape(
            List<ExpiryTermNode> nodes,
            double frontToNextSpread,
            double frontToFarSpread
    ) {
        if (Math.abs(frontToNextSpread) <= FLAT_SLOPE_TOLERANCE
                && Math.abs(frontToFarSpread) <= FLAT_SLOPE_TOLERANCE) {
            return TermStructureShape.FLAT;
        }
        if (nodes.size() >= 3) {
            double iv1 = nodes.get(0).forwardInterpolatedAtmIv();
            double iv2 = nodes.get(1).forwardInterpolatedAtmIv();
            double iv3 = nodes.get(2).forwardInterpolatedAtmIv();
            if (iv2 > iv1 + FLAT_SLOPE_TOLERANCE && iv2 > iv3 + FLAT_SLOPE_TOLERANCE) {
                return TermStructureShape.HUMPED;
            }
        }
        if (frontToFarSpread > FLAT_SLOPE_TOLERANCE) {
            return TermStructureShape.CONTANGO_UPWARD_SLOPING;
        }
        if (frontToFarSpread < -FLAT_SLOPE_TOLERANCE) {
            return TermStructureShape.BACKWARDATION_INVERTED;
        }
        return TermStructureShape.FLAT;
    }
}