package com.marketanalytics.marketstate.store;

import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;

import java.time.LocalDate;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * Storage contract for maintaining and querying latest market state observations.
 */
public interface MarketStateStore {

    void putUnderlyingState(UnderlyingMarketState state);

    void putOptionState(OptionMarketState state);

    void putFuturesState(FuturesMarketState state);

    Optional<InstrumentQuoteState> findQuoteByToken(long instrumentToken);

    Optional<InstrumentQuoteState> findQuoteByIdentity(InstrumentIdentity identity);

    Optional<UnderlyingMarketState> findUnderlyingState(String underlyingSymbol);

    Optional<OptionMarketState> findOptionStateByToken(long instrumentToken);

    Optional<OptionMarketState> findOptionStateByIdentity(InstrumentIdentity identity);

    List<OptionMarketState> findOptionStatesByExpiry(String underlyingSymbol, LocalDate expiryDate);

    Optional<FuturesMarketState> findFuturesStateByToken(long instrumentToken);

    List<FuturesMarketState> findFuturesStatesByUnderlying(String underlyingSymbol);

    Optional<FuturesMarketState> findFuturesStateByExpiry(String underlyingSymbol, LocalDate expiryDate);

    Collection<UnderlyingMarketState> getAllUnderlyingStates();

    Collection<OptionMarketState> getAllOptionStates();

    Collection<FuturesMarketState> getAllFuturesStates();

    void clearAll();
}