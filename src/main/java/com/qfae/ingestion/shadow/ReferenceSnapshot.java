package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;

import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Bounded, immutable, operator-attested effective/availability evidence for one deployment generation. */
public final class ReferenceSnapshot {
    public record Entry(Binding binding, Instant effectiveFrom, Instant effectiveTo, Instant knownAt,
                        Instant expiresAt) {}
    public record Session(String exchange, String segment, Instant from, Instant to, Instant knownAt) {}
    public record Manifest(String generation, List<Entry> entries, List<Session> sessions) {}
    public record Resolution(Binding binding, Reason reason, Instant expiresAt) {
        Resolution(Binding binding, Reason reason) { this(binding, reason, null); }
    }
    private record ProviderToken(String provider, long token) {}

    private final String generation;
    private final Map<UUID, List<Entry>> ids;
    private final Map<ProviderToken, List<Entry>> tokens;
    private final Map<String, List<Session>> sessions;
    private final Map<UUID, List<Entry>> byUnderlying;

    public ReferenceSnapshot(Manifest manifest) {
        generation = Objects.requireNonNull(manifest.generation());
        if (generation.isBlank() || manifest.entries().isEmpty()
                || manifest.entries().size() > 10_000 || manifest.sessions().size() > 1024) {
            throw new IllegalArgumentException("Invalid reference generation or catalog bounds");
        }
        ids = index(manifest.entries(), entry -> entry.binding().canonicalId());
        tokens = index(manifest.entries(), entry -> new ProviderToken(entry.binding().provider(), entry.binding().providerToken()));
        sessions = index(manifest.sessions(), session -> session.exchange() + "/" + session.segment());
        byUnderlying = index(manifest.entries(), entry -> entry.binding().underlyingId());
        Set<UUID> underlyings = new HashSet<>();
        for (Entry entry : manifest.entries()) {
            Binding b = entry.binding();
            if (b.product() == Product.SPOT && b.canonicalId().equals(b.underlyingId())) {
                underlyings.add(b.canonicalId());
            }
        }
        for (Entry entry : manifest.entries()) {
            Binding b = entry.binding();
            if (!underlyings.contains(b.underlyingId()) || b.product() == null || b.provider() == null
                    || !b.provider().matches("[a-z][a-z0-9_-]{0,31}") || b.providerToken() <= 0
                    || missing(b.exchange()) || missing(b.segment()) || missing(b.symbol())
                    || b.specVersion() == null || b.specVersion().isBlank()
                    || entry.effectiveFrom() == null || entry.knownAt() == null
                    || (entry.effectiveTo() != null && !entry.effectiveFrom().isBefore(entry.effectiveTo()))
                    || (b.product() != Product.SPOT && (b.expiry() == null || entry.expiresAt() == null))
                    || (b.product() == Product.OPTION && (b.side() == null || b.strike() == null || b.strike().signum() <= 0))
                    || (b.lotSize() != null && b.lotSize() <= 0)
                    || (b.tickSize() != null && b.tickSize().signum() <= 0)) {
                throw new IllegalArgumentException("Invalid instrument reference entry");
            }
        }
        for (Session session : manifest.sessions()) {
            if (missing(session.exchange()) || missing(session.segment())
                    || session.from() == null || session.to() == null || session.knownAt() == null
                    || !session.from().isBefore(session.to())) {
                throw new IllegalArgumentException("Invalid session interval");
            }
        }
    }

    public String generation() {
        return generation;
    }

    List<Binding> cohort(ChainCut cut, Product product) {
        return byUnderlying.getOrDefault(cut.underlying(), List.of()).stream()
                .filter(e -> e.binding().product() == product)
                .filter(e -> product == Product.SPOT || e.binding().exchange().equals(cut.exchange()))
                .filter(e -> product != Product.OPTION || e.binding().segment().equals(cut.segment())
                        && cut.expiry().equals(e.expiresAt()))
                .filter(e -> e.expiresAt() == null || cut.marketCut().isBefore(e.expiresAt()))
                .filter(e -> effective(e, cut.marketCut(), cut.knowledgeCut()))
                .map(Entry::binding)
                .sorted(java.util.Comparator.comparing(Binding::canonicalId))
                .toList();
    }

    Resolution resolve(UUID canonical, String provider, long token, Instant at, Instant knownAt) {
        return resolve(canonical, provider, token, at, at, knownAt);
    }

    Resolution resolve(UUID canonical, String provider, long token, Instant at, Instant through, Instant knownAt) {
        if (at == null || knownAt == null) {
            return new Resolution(null, Reason.CLOCK_UNVERIFIED);
        }
        if (canonical == null && provider == null) {
            return new Resolution(null, Reason.MISSING_REFERENCE);
        }
        List<Entry> candidates = canonical != null ? ids.getOrDefault(canonical, List.of())
                : tokens.getOrDefault(new ProviderToken(provider, token), List.of());
        var effective = candidates.stream().filter(entry -> effective(entry, at, knownAt)).toList();
        var matching = effective.stream().filter(entry -> entry.binding().providerToken() == token
                && (provider == null || provider.equals(entry.binding().provider()))).toList();
        if (matching.isEmpty()) {
            return new Resolution(null, effective.isEmpty() ? Reason.MISSING_REFERENCE : Reason.IDENTITY_CONFLICT);
        }
        if (matching.size() != 1) {
            return new Resolution(null, Reason.AMBIGUOUS_IDENTITY);
        }
        Entry entry = matching.getFirst();
        Binding binding = entry.binding();
        if (entry.effectiveTo() != null && !through.isBefore(entry.effectiveTo())) {
            return new Resolution(binding, Reason.MISSING_REFERENCE);
        }
        boolean overlapping = tokens.get(new ProviderToken(binding.provider(), token)).stream()
                .anyMatch(candidate -> candidate != entry && !candidate.knownAt().isAfter(knownAt)
                        && !candidate.effectiveFrom().isAfter(through)
                        && (candidate.effectiveTo() == null || candidate.effectiveTo().isAfter(at)));
        if (overlapping) {
            return new Resolution(null, Reason.AMBIGUOUS_IDENTITY);
        }
        if (entry.expiresAt() != null && !through.isBefore(entry.expiresAt())) {
            return new Resolution(binding, Reason.EXPIRED);
        }
        boolean open = sessions.getOrDefault(binding.exchange() + "/" + binding.segment(), List.of()).stream()
                .anyMatch(session -> !at.isBefore(session.from()) && through.isBefore(session.to())
                        && !session.knownAt().isAfter(knownAt));
        return new Resolution(binding, open ? Reason.ACCEPTED : Reason.OUTSIDE_SESSION, entry.expiresAt());
    }

    Binding bindingAt(UUID id, String provider, Instant at, Instant known) {
        var matches = ids.getOrDefault(id, List.of()).stream()
                .filter(entry -> provider.equals(entry.binding().provider()) && effective(entry, at, known)).toList();
        if (matches.size() != 1) return null;
        var binding = matches.getFirst().binding();
        var resolved = resolve(id, provider, binding.providerToken(), at, known);
        return resolved.reason() == Reason.ACCEPTED ? resolved.binding() : null;
    }

    boolean closesSession(Binding binding, Instant start, Instant end, Instant knownAt) {
        return sessions.getOrDefault(binding.exchange() + "/" + binding.segment(), List.of()).stream()
                .anyMatch(session -> !start.isBefore(session.from()) && end.equals(session.to())
                        && !session.knownAt().isAfter(knownAt));
    }

    boolean sameSession(Binding binding, Instant then, Instant now, Instant knownAt) {
        return sessions.getOrDefault(binding.exchange() + "/" + binding.segment(), List.of()).stream()
                .anyMatch(session -> !then.isBefore(session.from()) && now.isBefore(session.to())
                        && !session.knownAt().isAfter(knownAt));
    }

    private static boolean effective(Entry entry, Instant at, Instant knownAt) {
        return !at.isBefore(entry.effectiveFrom()) && !entry.knownAt().isAfter(knownAt)
                && (entry.effectiveTo() == null || at.isBefore(entry.effectiveTo()));
    }

    private static boolean missing(String text) {
        return text == null || text.isBlank();
    }

    private static <K, V> Map<K, List<V>> index(List<V> values, java.util.function.Function<V, K> key) {
        Map<K, List<V>> result = new HashMap<>();
        for (V value : values) {
            result.computeIfAbsent(Objects.requireNonNull(key.apply(value)), ignored -> new java.util.ArrayList<>()).add(value);
        }
        result.replaceAll((ignored, entries) -> List.copyOf(entries));
        return Map.copyOf(result);
    }
}
