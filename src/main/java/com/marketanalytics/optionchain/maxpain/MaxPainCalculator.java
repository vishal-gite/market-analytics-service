package com.marketanalytics.optionchain.maxpain;

import com.marketanalytics.optionchain.maxpain.MaxPainResult.StrikeSettlementPayoff;
import com.marketanalytics.optionchain.maxpain.SettlementPayoffCalculator.ValidStrikeOiNode;
import com.marketanalytics.optionchain.model.StrikeAnalytics;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Calculates the expiry Max Pain strike and full settlement payoff curve.
 * Enforces Section 10.6 rules:
 * - Same expiry only
 * - Missing OI is never treated as zero (incomplete strikes are identified and excluded)
 * - Ties are explicitly recorded and deterministically resolved (nearest to Spot)
 * - OI unit semantics and contract lot size are documented in the output
 */
@Component
public class MaxPainCalculator {

    private static final String OI_UNIT_SEMANTICS = "CONTRACT_QUANTITY_UNITS";

    private final SettlementPayoffCalculator payoffCalculator;

    public MaxPainCalculator(SettlementPayoffCalculator payoffCalculator) {
        this.payoffCalculator = payoffCalculator;
    }

    public MaxPainResult calculateMaxPain(
            String underlyingSymbol,
            LocalDate expiryDate,
            BigDecimal spotPrice,
            int contractLotSize,
            List<StrikeAnalytics> chainStrikes,
            Instant marketAsOfTimestamp
    ) {
        List<String> flags = new ArrayList<>();
        if (chainStrikes == null || chainStrikes.isEmpty() || spotPrice == null || spotPrice.compareTo(BigDecimal.ZERO) <= 0) {
            flags.add("EMPTY_CHAIN_OR_INVALID_SPOT_FOR_MAX_PAIN");
            return MaxPainResult.invalid(
                    underlyingSymbol, expiryDate, spotPrice, 0, 0, contractLotSize, marketAsOfTimestamp, flags
            );
        }

        List<ValidStrikeOiNode> validNodes = new ArrayList<>(chainStrikes.size());
        int excludedDueToMissingOi = 0;
        long totalChainOi = 0L;

        for (StrikeAnalytics sa : chainStrikes) {
            if (!sa.pairOiComplete()
                    || sa.callLeg() == null || !sa.callLeg().hasValidOi()
                    || sa.putLeg() == null || !sa.putLeg().hasValidOi()) {
                excludedDueToMissingOi++;
                continue;
            }
            long cOi = sa.callLeg().openInterest();
            long pOi = sa.putLeg().openInterest();
            totalChainOi += (cOi + pOi);
            validNodes.add(new ValidStrikeOiNode(sa.strikePrice(), cOi, pOi));
        }

        if (excludedDueToMissingOi > 0) {
            flags.add("EXCLUDED_INCOMPLETE_OI_STRIKES:" + excludedDueToMissingOi);
        }

        if (validNodes.size() < 3 || totalChainOi <= 0L) {
            flags.add("INSUFFICIENT_VALID_OI_STRIKES_FOR_MAX_PAIN:" + validNodes.size());
            return MaxPainResult.invalid(
                    underlyingSymbol,
                    expiryDate,
                    spotPrice,
                    chainStrikes.size(),
                    excludedDueToMissingOi,
                    contractLotSize,
                    marketAsOfTimestamp,
                    flags
            );
        }

        List<StrikeSettlementPayoff> payoffCurve = new ArrayList<>(validNodes.size());
        BigDecimal minPayoff = null;

        for (ValidStrikeOiNode candidate : validNodes) {
            StrikeSettlementPayoff payoff = payoffCalculator.calculatePayoffAtCandidatePrice(
                    candidate.strikePrice(),
                    validNodes
            );
            payoffCurve.add(payoff);
            if (minPayoff == null || payoff.aggregateTotalPayoff().compareTo(minPayoff) < 0) {
                minPayoff = payoff.aggregateTotalPayoff();
            }
        }

        // Collect all candidate strikes that tie for the exact minimum aggregate payoff
        List<StrikeSettlementPayoff> tiedCandidates = new ArrayList<>();
        for (StrikeSettlementPayoff p : payoffCurve) {
            if (p.aggregateTotalPayoff().compareTo(minPayoff) == 0) {
                tiedCandidates.add(p);
            }
        }

        boolean tieDetected = tiedCandidates.size() > 1;
        if (tieDetected) {
            flags.add("MAX_PAIN_TIE_DETECTED_COUNT:" + tiedCandidates.size());
        }

        // Deterministic tie-breaker: select candidate nearest to current underlying spotPrice (then lower strike)
        StrikeSettlementPayoff winningPayoff = tiedCandidates.stream()
                .min(Comparator.comparing((StrikeSettlementPayoff p) -> p.candidateSettlementStrike().subtract(spotPrice).abs())
                        .thenComparing(StrikeSettlementPayoff::candidateSettlementStrike))
                .orElseThrow();

        BigDecimal maxPainStrike = winningPayoff.candidateSettlementStrike();
        BigDecimal spotSpread = spotPrice.subtract(maxPainStrike).setScale(4, RoundingMode.HALF_UP);
        Double spotDistPct = (spotSpread.doubleValue() / spotPrice.doubleValue()) * 100.0;

        List<BigDecimal> tiedStrikes = tiedCandidates.stream()
                .map(StrikeSettlementPayoff::candidateSettlementStrike)
                .toList();

        Instant effectiveAsOf = marketAsOfTimestamp != null ? marketAsOfTimestamp : Instant.now();

        return new MaxPainResult(
                underlyingSymbol,
                expiryDate,
                spotPrice,
                maxPainStrike,
                winningPayoff.aggregateTotalPayoff(),
                winningPayoff.aggregateCallPayoff(),
                winningPayoff.aggregatePutPayoff(),
                spotSpread,
                spotDistPct,
                tiedStrikes,
                tieDetected,
                chainStrikes.size(),
                validNodes.size(),
                excludedDueToMissingOi,
                contractLotSize > 0 ? contractLotSize : 1,
                OI_UNIT_SEMANTICS,
                payoffCurve,
                true,
                effectiveAsOf,
                Instant.now(),
                flags
        );
    }
}