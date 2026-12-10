package com.marketanalytics.observability.tracing;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class TraceHeaderSupportTest {

    @Test
    void createsChildContextAndPreservesValidParentFlagsAndState() {
        String traceId = "1234567890";
        String parentTraceparent = "00-000000000000000000000000499602d2-0123456789abcdef-00";
        String tracestate = "vendor=value,other=another";

        TraceHeaderSupport.Context context =
                TraceHeaderSupport.child(traceId, parentTraceparent, tracestate);

        assertEquals(traceId, context.traceId());
        assertEquals("0123456789abcdef", context.parentSpanId());
        assertEquals(tracestate, context.tracestate());
        assertNotEquals(context.parentSpanId(), context.spanId());
        assertEquals("00-000000000000000000000000499602d2-" + context.spanId() + "-00",
                context.traceparent());
    }

    @Test
    void discardsMismatchedOrInvalidW3cContext() {
        TraceHeaderSupport.Context mismatched = TraceHeaderSupport.child(
                "1234567890",
                "00-00000000000000000000000000000001-0123456789abcdef-01",
                "vendor=value"
        );
        TraceHeaderSupport.Context zeroSpan = TraceHeaderSupport.child(
                "1234567890",
                "00-000000000000000000000000499602d2-0000000000000000-01",
                "vendor=value"
        );

        assertNull(mismatched.parentSpanId());
        assertNull(mismatched.tracestate());
        assertNull(zeroSpan.parentSpanId());
        assertNull(zeroSpan.tracestate());
    }

    @Test
    void rejectsMalformedTraceStateWithoutRejectingTheTrace() {
        TraceHeaderSupport.Context context = TraceHeaderSupport.child(
                "1234567890",
                "00-000000000000000000000000499602d2-0123456789abcdef-01",
                "vendor=value, vendor=duplicate"
        );

        assertEquals("0123456789abcdef", context.parentSpanId());
        assertNull(context.tracestate());
        assertFalse(context.traceparent().isBlank());
    }
}
