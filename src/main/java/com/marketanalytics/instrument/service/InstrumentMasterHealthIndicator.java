package com.marketanalytics.instrument.service;

import com.marketanalytics.instrument.model.InstrumentMasterVersion;
import com.marketanalytics.instrument.registry.InstrumentRegistry;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

@Component("instrumentMaster")
public class InstrumentMasterHealthIndicator implements HealthIndicator {

    private final InstrumentRegistry instrumentRegistry;

    public InstrumentMasterHealthIndicator(InstrumentRegistry instrumentRegistry) {
        this.instrumentRegistry = instrumentRegistry;
    }

    @Override
    public Health health() {
        InstrumentMasterVersion version = instrumentRegistry.getActiveMasterVersion().orElse(null);
        int instrumentCount = instrumentRegistry.getAllActiveInstruments().size();
        if (version == null || instrumentCount == 0) {
            return Health.down()
                    .withDetail("state", "NOT_LOADED")
                    .withDetail("instrumentCount", instrumentCount)
                    .build();
        }
        return Health.up()
                .withDetail("versionId", version.versionId())
                .withDetail("instrumentCount", instrumentCount)
                .build();
    }
}
