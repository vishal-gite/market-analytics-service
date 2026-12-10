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