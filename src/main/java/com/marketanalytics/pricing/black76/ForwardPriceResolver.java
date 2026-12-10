package com.marketanalytics.pricing.black76;

import com.marketanalytics.pricing.model.PricingInput;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

@Component
public class ForwardPriceResolver {

    /**
     * Reads the explicit model coordinate supplied by the caller.
     */
    public BigDecimal resolveForwardPrice(PricingInput input) {
        if (input.forwardPrice() != null && input.forwardPrice().compareTo(BigDecimal.ZERO) > 0) {
            return input.forwardPrice();
        }
        throw new IllegalArgumentException("Black-76 requires an explicit positive forward");
    }
}
