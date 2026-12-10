package com.marketanalytics.optionchain.maxpain;

import com.marketanalytics.optionchain.maxpain.MaxPainResult.StrikeSettlementPayoff;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;

/**
 * Computes aggregate Call and Put option writer intrinsic settlement liability for a candidate settlement price S:
 * CallPayoff(S)  = sum_i( CE_OI_i * max(0, S - K_i) )
 * PutPayoff(S)   = sum_i( PE_OI_i * max(0, K_i - S) )
 * TotalPayoff(S) = CallPayoff(S) + PutPayoff(S)
 */
@Component
public class SettlementPayoffCalculator {

    public record GrossStrike(BigDecimal strike, BigDecimal callUnits, BigDecimal putUnits) {}
    public record Minimum(BigDecimal strike, BigDecimal payoff, List<BigDecimal> tiedStrikes) {}

    /** Exact M29 sweep for ascending distinct strikes and already normalized nonnegative quantities. */
    public static Minimum minimum(List<GrossStrike> strikes, BigDecimal spot) {
        if (strikes.isEmpty() || spot == null || spot.signum() <= 0) return null;
        BigDecimal puts = BigDecimal.ZERO, weightedPuts = BigDecimal.ZERO;
        BigDecimal calls = BigDecimal.ZERO, weightedCalls = BigDecimal.ZERO, prior = BigDecimal.ZERO;
        for (var row : strikes) {
            if (row.strike().compareTo(prior) <= 0 || row.callUnits().signum() < 0 || row.putUnits().signum() < 0) {
                throw new IllegalArgumentException("Invalid ordered OI support");
            }
            puts = puts.add(row.putUnits());
            weightedPuts = weightedPuts.add(row.strike().multiply(row.putUnits()));
            prior = row.strike();
        }
        BigDecimal best = null;
        var ties = new java.util.ArrayList<BigDecimal>();
        for (var row : strikes) {
            BigDecimal strike = row.strike();
            puts = puts.subtract(row.putUnits());
            weightedPuts = weightedPuts.subtract(strike.multiply(row.putUnits()));
            BigDecimal payoff = calls.multiply(strike).subtract(weightedCalls)
                    .add(weightedPuts.subtract(strike.multiply(puts)));
            if (best == null || payoff.compareTo(best) < 0) {
                best = payoff;
                ties.clear();
            }
            if (payoff.compareTo(best) == 0) ties.add(strike);
            calls = calls.add(row.callUnits());
            weightedCalls = weightedCalls.add(strike.multiply(row.callUnits()));
        }
        var winner = ties.stream().min(java.util.Comparator.comparing((BigDecimal k) -> k.subtract(spot).abs())
                .thenComparing(BigDecimal::compareTo)).orElseThrow();
        return new Minimum(winner, best, List.copyOf(ties));
    }

    public record ValidStrikeOiNode(
            BigDecimal strikePrice,
            long callOpenInterest,
            long putOpenInterest
    ) {}

    public StrikeSettlementPayoff calculatePayoffAtCandidatePrice(
            BigDecimal candidateSettlementPrice,
            List<ValidStrikeOiNode> validStrikeNodes
    ) {
        BigDecimal totalCallPayoff = BigDecimal.ZERO;
        BigDecimal totalPutPayoff = BigDecimal.ZERO;

        for (ValidStrikeOiNode node : validStrikeNodes) {
            BigDecimal strike = node.strikePrice();

            // Call intrinsic value max(0, S - K_i)
            if (candidateSettlementPrice.compareTo(strike) > 0 && node.callOpenInterest() > 0L) {
                BigDecimal callIntrinsic = candidateSettlementPrice.subtract(strike);
                BigDecimal callLiability = callIntrinsic.multiply(BigDecimal.valueOf(node.callOpenInterest()));
                totalCallPayoff = totalCallPayoff.add(callLiability);
            }

            // Put intrinsic value max(0, K_i - S)
            if (strike.compareTo(candidateSettlementPrice) > 0 && node.putOpenInterest() > 0L) {
                BigDecimal putIntrinsic = strike.subtract(candidateSettlementPrice);
                BigDecimal putLiability = putIntrinsic.multiply(BigDecimal.valueOf(node.putOpenInterest()));
                totalPutPayoff = totalPutPayoff.add(putLiability);
            }
        }

        BigDecimal scaledCall = totalCallPayoff.setScale(2, RoundingMode.HALF_UP);
        BigDecimal scaledPut = totalPutPayoff.setScale(2, RoundingMode.HALF_UP);
        BigDecimal scaledTotal = scaledCall.add(scaledPut).setScale(2, RoundingMode.HALF_UP);

        return new StrikeSettlementPayoff(
                candidateSettlementPrice,
                scaledCall,
                scaledPut,
                scaledTotal
        );
    }
}
