package com.marketanalytics.observability.tracing;

import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class TraceHeaderSupport {
    private static final Pattern TRACE_ID = Pattern.compile("[0-9]{10}");
    private static final Pattern TRACEPARENT = Pattern.compile(
            "00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})"
    );
    private static final Pattern TRACESTATE_MEMBER = Pattern.compile(
            "([a-z0-9][_\\-*/a-z0-9]{0,255}|[a-z0-9][_\\-*/a-z0-9]{0,240}@[a-z0-9][_\\-*/a-z0-9]{0,13})=([\\x20-\\x2b\\x2d-\\x3c\\x3e-\\x7e]{1,256})"
    );

    private TraceHeaderSupport() {}

    public record Context(String traceId, String spanId, String parentSpanId, String traceparent,
                          String tracestate) {}

    public static boolean validTraceId(String value) {
        return value != null && TRACE_ID.matcher(value).matches();
    }

    public static Context child(String traceId, String incomingTraceparent) {
        return child(traceId, incomingTraceparent, null);
    }

    public static Context child(String traceId, String incomingTraceparent, String incomingTracestate) {
        if (!validTraceId(traceId)) {
            throw new IllegalArgumentException("traceId must contain exactly 10 digits");
        }
        String spanId = newSpanId();
        String parentSpanId = null;
        String flags = "01";
        if (incomingTraceparent != null) {
            Matcher match = TRACEPARENT.matcher(incomingTraceparent);
            if (match.matches()
                    && !allZero(match.group(1))
                    && !allZero(match.group(2))
                    && java.math.BigInteger.valueOf(Long.parseLong(traceId))
                    .equals(new java.math.BigInteger(match.group(1), 16))) {
                parentSpanId = match.group(2);
                flags = match.group(3);
            }
        }
        String tracestate = parentSpanId != null && validTracestate(incomingTracestate)
                ? incomingTracestate : null;
        return new Context(traceId, spanId, parentSpanId, traceparent(traceId, spanId, flags), tracestate);
    }

    public static String traceparent(String traceId, String spanId) {
        return traceparent(traceId, spanId, "01");
    }

    private static String traceparent(String traceId, String spanId, String flags) {
        return "00-%032x-%s-%s".formatted(Long.parseLong(traceId), spanId, flags);
    }

    private static String newSpanId() {
        String spanId;
        do {
            spanId = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        } while (allZero(spanId));
        return spanId;
    }

    private static boolean allZero(String value) {
        return value.chars().allMatch(character -> character == '0');
    }

    private static boolean validTracestate(String value) {
        if (value == null || value.isEmpty() || value.length() > 512) {
            return false;
        }
        String[] members = value.split(",", -1);
        if (members.length > 32) {
            return false;
        }
        Set<String> keys = new HashSet<>();
        for (String member : members) {
            String trimmed = member.trim();
            Matcher matcher = TRACESTATE_MEMBER.matcher(trimmed);
            if (!matcher.matches() || !keys.add(matcher.group(1))) {
                return false;
            }
        }
        return true;
    }
}
