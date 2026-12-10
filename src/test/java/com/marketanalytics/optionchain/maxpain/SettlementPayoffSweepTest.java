package com.marketanalytics.optionchain.maxpain;

import java.math.BigDecimal;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

class SettlementPayoffSweepTest {
    @Test
    void sweepUsesUnderlyingUnitsAndResolvesExactTies() {
        var minimum = SettlementPayoffCalculator.minimum(List.of(row(90, 1, 5), row(100, 2, 2), row(110, 3, 1)),
                BigDecimal.valueOf(107));
        assertEquals(BigDecimal.valueOf(100), minimum.strike());
        assertEquals(BigDecimal.valueOf(20), minimum.payoff());
        var flat = SettlementPayoffCalculator.minimum(List.of(row(90, 1, 0), row(100, 0, 0), row(110, 0, 1)),
                BigDecimal.valueOf(105));
        assertEquals(BigDecimal.valueOf(100), flat.strike());
        assertEquals(List.of(BigDecimal.valueOf(90), BigDecimal.valueOf(100), BigDecimal.valueOf(110)), flat.tiedStrikes());
    }

    private static SettlementPayoffCalculator.GrossStrike row(long strike, long callUnits, long putUnits) {
        return new SettlementPayoffCalculator.GrossStrike(BigDecimal.valueOf(strike),
                BigDecimal.valueOf(callUnits), BigDecimal.valueOf(putUnits));
    }
}
