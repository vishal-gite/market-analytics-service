package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.UUID;

/** Versioned UTF-8 canonical JSON determinants for private shadow commands and revisions. */
final class CutIdentity {
    private static final JsonMapper JSON = JsonMapper.builder().addModule(new JavaTimeModule())
            .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS).build();

    private CutIdentity() {}

    static String hash(Object... values) {
        return HexFormat.of().formatHex(digest(values));
    }

    static UUID id(Object... values) {
        var bytes = digest(values);
        bytes[6] = (byte) ((bytes[6] & 0x0f) | 0x80);
        bytes[8] = (byte) ((bytes[8] & 0x3f) | 0x80);
        var uuid = ByteBuffer.wrap(bytes);
        return new UUID(uuid.getLong(), uuid.getLong());
    }

    static UUID revision(String logicalKey, String config, ChainCut cut,
                         Object result, String completeness, Object reasons) {
        ObjectNode determinants = JSON.valueToTree(cut);
        determinants.remove(Arrays.asList("deadline", "epoch", "prefix"));
        if (cut.carry().ivHistoryReference() == null) ((ObjectNode) determinants.path("carry")).remove("ivHistoryReference");
        if (cut.revisionAuthority() == null) determinants.remove("revisionAuthority");
        else ((ObjectNode) determinants.path("revisionAuthority")).remove("predecessorEvent");
        ObjectNode payload = result == null ? null : JSON.valueToTree(result);
        if (payload != null) payload.remove(Arrays.asList("observedShardPositions", "causalPrefix"));
        return id("chain-revision-v2", logicalKey, config, determinants, payload, completeness, reasons);
    }

    private static byte[] digest(Object[] values) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(JSON.writeValueAsBytes(values));
        } catch (NoSuchAlgorithmException | com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new IllegalStateException("Cannot encode chain determinants", failure);
        }
    }
}
