package com.marketanalytics.instrument.validation;

import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.FuturesContractMetadata;
import com.marketanalytics.instrument.model.InstrumentMasterVersion;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Validates instrument master versions and contract metadata before registration.
 * Ensures corrupt or incomplete upstream contracts never enter the analytics state.
 */
@Component
public class InstrumentMetadataValidator {

    private static final Set<String> SUPPORTED_DERIVATIVE_UNDERLYINGS = Set.of("NIFTY", "BANKNIFTY", "FINNIFTY");
    private static final Set<String> SUPPORTED_SPOT_SYMBOLS = Set.of("NIFTY", "NIFTY 50", "BANKNIFTY", "NIFTY BANK", "INDIA VIX", "FINNIFTY", "NIFTY FIN SERVICE");

    public record ValidationResult(
            boolean valid,
            List<String> violations
    ) {
        public static ValidationResult ok() {
            return new ValidationResult(true, List.of());
        }
    }

    public ValidationResult validateMasterVersion(InstrumentMasterVersion version) {
        List<String> errors = new ArrayList<>();
        if (version == null) {
            return new ValidationResult(false, List.of("InstrumentMasterVersion is null"));
        }
        if (version.versionId() == null) {
            errors.add("versionId is null");
        }
        if (version.checksumSha256() == null || version.checksumSha256().isBlank()) {
            errors.add("checksumSha256 is blank");
        }
        if (!version.isActiveStatus()) {
            errors.add("Master version status is not ACTIVE/VERIFIED: " + version.status());
        }
        return new ValidationResult(errors.isEmpty(), List.copyOf(errors));
    }

    public ValidationResult validateInstrument(AnalyticsInstrument instrument, LocalDate referenceValuationDate) {
        List<String> errors = new ArrayList<>();
        if (instrument == null) {
            return new ValidationResult(false, List.of("AnalyticsInstrument is null"));
        }

        if (instrument.instrumentToken() <= 0) {
            errors.add("instrumentToken must be > 0");
        }
        if (instrument.masterVersionId() == null) {
            errors.add("masterVersionId is null");
        }
        if (instrument.tradingSymbol() == null || instrument.tradingSymbol().isBlank()) {
            errors.add("tradingSymbol is blank");
        }
        if (instrument.underlyingSymbol() == null || instrument.underlyingSymbol().isBlank()) {
            errors.add("underlyingSymbol is blank");
        }
        if (instrument.exchange() == null || instrument.exchange().isBlank()) {
            errors.add("exchange is blank");
        }
        if (instrument.lotSize() <= 0) {
            errors.add("lotSize must be > 0, found: " + instrument.lotSize());
        }
        if (instrument.tickSize() == null || instrument.tickSize().compareTo(BigDecimal.ZERO) <= 0) {
            errors.add("tickSize must be > 0, found: " + instrument.tickSize());
        }

        switch (instrument) {
            case OptionContractMetadata opt -> validateOptionSpecifics(opt, referenceValuationDate, errors);
            case FuturesContractMetadata fut -> validateFuturesSpecifics(fut, referenceValuationDate, errors);
            case UnderlyingMetadata und -> validateUnderlyingSpecifics(und, errors);
        }

        return new ValidationResult(errors.isEmpty(), List.copyOf(errors));
    }

    private void validateOptionSpecifics(
            OptionContractMetadata opt,
            LocalDate referenceDate,
            List<String> errors
    ) {
        if (!SUPPORTED_DERIVATIVE_UNDERLYINGS.contains(opt.underlyingSymbol().toUpperCase())) {
            errors.add("Unsupported option underlyingSymbol: " + opt.underlyingSymbol());
        }
        if (opt.expiryDate() == null) {
            errors.add("Option expiryDate is null");
        } else if (referenceDate != null && opt.expiryDate().isBefore(referenceDate.minusYears(5))) {
            errors.add("Option expiryDate is unreasonably old: " + opt.expiryDate());
        }
        if (opt.strikePrice() == null || opt.strikePrice().compareTo(BigDecimal.ZERO) <= 0) {
            errors.add("Option strikePrice must be > 0");
        } else if (opt.tickSize() != null && opt.strikePrice().compareTo(opt.tickSize()) <= 0) {
            errors.add("Option strikePrice (" + opt.strikePrice() + ") must be distinct from and greater than tickSize (" + opt.tickSize() + ")");
        }
        if (opt.optionType() == null) {
            errors.add("Option optionType (CE/PE) is null");
        }
        if (opt.exerciseStyle() != AnalyticsInstrument.ExerciseStyle.EUROPEAN) {
            errors.add("Indian index options must have EUROPEAN exercise style, found: " + opt.exerciseStyle());
        }
    }

    private void validateFuturesSpecifics(
            FuturesContractMetadata fut,
            LocalDate referenceDate,
            List<String> errors
    ) {
        if (!SUPPORTED_DERIVATIVE_UNDERLYINGS.contains(fut.underlyingSymbol().toUpperCase())) {
            errors.add("Unsupported futures underlyingSymbol: " + fut.underlyingSymbol());
        }
        if (fut.expiryDate() == null) {
            errors.add("Futures expiryDate is null");
        } else if (referenceDate != null && fut.expiryDate().isBefore(referenceDate.minusYears(5))) {
            errors.add("Futures expiryDate is unreasonably old: " + fut.expiryDate());
        }
    }

    private void validateUnderlyingSpecifics(UnderlyingMetadata und, List<String> errors) {
        if (!SUPPORTED_SPOT_SYMBOLS.contains(und.tradingSymbol().toUpperCase())
                && !SUPPORTED_SPOT_SYMBOLS.contains(und.underlyingSymbol().toUpperCase())) {
            errors.add("Unsupported underlying index symbol: " + und.tradingSymbol());
        }
        if (und.expectsOpenInterestInTick() || und.expectsOrderBookDepthInTick()) {
            errors.add("Index underlying metadata must not expect OI or 5-level depth in ticks");
        }
    }
}