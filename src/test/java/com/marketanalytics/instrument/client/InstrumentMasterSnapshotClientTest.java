package com.marketanalytics.instrument.client;

import com.marketanalytics.instrument.client.MarketDataInstrumentClient.UpstreamDerivativeContractDto;
import com.marketanalytics.instrument.model.InstrumentMasterVersion;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class InstrumentMasterSnapshotClientTest {

    @Test
    void acceptsSnapshotOnlyWhenConfiguredUnderlyingHasOptionContracts() {
        MarketDataInstrumentClient instrumentClient = mock(MarketDataInstrumentClient.class);
        UUID versionId = UUID.randomUUID();
        LocalDate expiry = LocalDate.now().plusDays(7);
        when(instrumentClient.fetchActiveMasterVersion()).thenReturn(Optional.of(version(versionId)));
        when(instrumentClient.fetchInstrumentBySymbol(anyString(), anyString())).thenReturn(Optional.empty());
        when(instrumentClient.fetchAvailableExpiries("NIFTY")).thenReturn(List.of(expiry));
        when(instrumentClient.fetchDerivativeChain("NIFTY", expiry)).thenReturn(List.of(
                new UpstreamDerivativeContractDto(
                        123L, versionId, "NIFTY", expiry, new BigDecimal("22000"),
                        "CE", 25, new BigDecimal("0.05"), "OPT", "NIFTYTESTCE", "NFO"
                ),
                new UpstreamDerivativeContractDto(
                        124L, versionId, "NIFTY", expiry, new BigDecimal("22000"),
                        "PE", 25, new BigDecimal("0.05"), "OPT", "NIFTYTESTPE", "NFO"
                )
        ));

        InstrumentMasterSnapshotClient snapshotClient =
                new InstrumentMasterSnapshotClient(instrumentClient, List.of("NIFTY"));

        var snapshot = snapshotClient.downloadCompleteActiveSnapshot();

        assertTrue(snapshot.isPresent());
        assertTrue(snapshot.get().instruments().stream().anyMatch(OptionContractMetadata.class::isInstance));
    }

    @Test
    void rejectsNonemptyFallbackOnlySnapshotWhenDerivativeChainsAreEmpty() {
        MarketDataInstrumentClient instrumentClient = mock(MarketDataInstrumentClient.class);
        when(instrumentClient.fetchActiveMasterVersion()).thenReturn(Optional.of(version(UUID.randomUUID())));
        when(instrumentClient.fetchInstrumentBySymbol(anyString(), anyString())).thenReturn(Optional.empty());
        when(instrumentClient.fetchAvailableExpiries("NIFTY")).thenReturn(List.of());
        when(instrumentClient.fetchDerivativeChain("NIFTY", null)).thenReturn(List.of());

        InstrumentMasterSnapshotClient snapshotClient =
                new InstrumentMasterSnapshotClient(instrumentClient, List.of("NIFTY"));

        assertTrue(snapshotClient.downloadCompleteActiveSnapshot().isEmpty());
    }

    @Test
    void rejectsExpiryWhenOnlyOneOptionSideWasLoaded() {
        MarketDataInstrumentClient instrumentClient = mock(MarketDataInstrumentClient.class);
        UUID versionId = UUID.randomUUID();
        LocalDate expiry = LocalDate.now().plusDays(7);
        when(instrumentClient.fetchActiveMasterVersion()).thenReturn(Optional.of(version(versionId)));
        when(instrumentClient.fetchInstrumentBySymbol(anyString(), anyString())).thenReturn(Optional.empty());
        when(instrumentClient.fetchAvailableExpiries("NIFTY")).thenReturn(List.of(expiry));
        when(instrumentClient.fetchDerivativeChain("NIFTY", expiry)).thenReturn(List.of(
                new UpstreamDerivativeContractDto(
                        123L, versionId, "NIFTY", expiry, new BigDecimal("22000"),
                        "CE", 25, new BigDecimal("0.05"), "OPT", "NIFTYTESTCE", "NFO"
                )
        ));

        InstrumentMasterSnapshotClient snapshotClient =
                new InstrumentMasterSnapshotClient(instrumentClient, List.of("NIFTY"));

        assertTrue(snapshotClient.downloadCompleteActiveSnapshot().isEmpty());
    }

    @Test
    void propagatesRequiredDerivativeEndpointFailureForRetry() {
        MarketDataInstrumentClient instrumentClient = mock(MarketDataInstrumentClient.class);
        when(instrumentClient.fetchActiveMasterVersion()).thenReturn(Optional.of(version(UUID.randomUUID())));
        when(instrumentClient.fetchInstrumentBySymbol(anyString(), anyString())).thenReturn(Optional.empty());
        when(instrumentClient.fetchAvailableExpiries("NIFTY"))
                .thenThrow(new IllegalStateException("Service 1 unavailable"));

        InstrumentMasterSnapshotClient snapshotClient =
                new InstrumentMasterSnapshotClient(instrumentClient, List.of("NIFTY"));

        assertThrows(IllegalStateException.class, snapshotClient::downloadCompleteActiveSnapshot);
    }

    private static InstrumentMasterVersion version(UUID versionId) {
        Instant now = Instant.now();
        return new InstrumentMasterVersion(
                versionId, 1, "checksum", "ACTIVE", 1, 0, 1, now, now, now
        );
    }
}
