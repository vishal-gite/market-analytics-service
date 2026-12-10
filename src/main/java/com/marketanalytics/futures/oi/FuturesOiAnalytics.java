package com.marketanalytics.futures.oi;

import org.springframework.stereotype.Component;

@Component
public class FuturesOiAnalytics {
    public Long computeOiDelta(Long currentOi, Long priorOi) {
        if (currentOi == null || priorOi == null || currentOi < 0L || priorOi < 0L) {
            return null;
        }
        return currentOi - priorOi;
    }
}