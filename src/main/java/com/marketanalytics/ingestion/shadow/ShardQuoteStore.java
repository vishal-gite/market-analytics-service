package com.marketanalytics.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.ingestion.shadow.CanonicalObservation.Reason;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;

/** Ordered per-observation rows, with one bounded count per shard-local instrument. */
final class ShardQuoteStore {
    private static final HexFormat HEX = HexFormat.of();

    private final KeyValueStore<String, byte[]> quotes;
    private final KeyValueStore<String, Long> counts;
    private final int capacity;

    ShardQuoteStore(KeyValueStore<String, byte[]> quotes, KeyValueStore<String, Long> counts, int capacity) {
        this.quotes = quotes;
        this.counts = counts;
        this.capacity = capacity;
    }

    Reason put(String instrument, CanonicalObservation observation, byte[] routed) {
        String row = prefix(instrument) + orderKey(observation);
        if (quotes.get(row) != null) {
            return Reason.DUPLICATE;
        }
        Long count = counts.get(instrument);
        if (count == null || count < capacity) {
            quotes.put(row, routed);
            counts.put(instrument, count == null ? 1L : count + 1);
            return Reason.ACCEPTED;
        }
        String oldest;
        try (var rows = quotes.range(prefix(instrument), upperBound(instrument))) {
            if (!rows.hasNext()) {
                throw new IllegalStateException("Quote history count has no stored observations");
            }
            oldest = rows.next().key;
        }
        if (row.compareTo(oldest) > 0) {
            quotes.put(row, routed);
            quotes.delete(oldest);
            return Reason.RETAINED_WITH_EVICTION;
        }
        return Reason.OUTSIDE_QUOTE_HISTORY;
    }

    static ShardHistory readHistory(ReadOnlyKeyValueStore<String, byte[]> store, String instrument, ObjectMapper json) {
        var observations = new ArrayList<CanonicalObservation>();
        try (var rows = store.range(prefix(instrument), upperBound(instrument))) {
            while (rows.hasNext()) {
                observations.add(json.readValue(rows.next().value, ShadowTopology.Routed.class).observation());
            }
        } catch (IOException e) {
            throw new IllegalStateException("Cannot decode shadow quote", e);
        }
        return new ShardHistory(observations);
    }

    private static String prefix(String key) {
        return key + "/";
    }

    private static String upperBound(String key) {
        return key + "0";
    }

    private static String orderKey(CanonicalObservation observation) {
        var source = observation.source();
        return timeKey(observation.clocks().marketAt()) + timeKey(observation.clocks().upstreamPublishedAt())
                + source.topic() + "/" + HEX.toHexDigits(source.partition()) + HEX.toHexDigits(source.offset());
    }

    private static String timeKey(Instant time) {
        return HEX.toHexDigits(time.getEpochSecond() ^ Long.MIN_VALUE) + HEX.toHexDigits(time.getNano());
    }
}
