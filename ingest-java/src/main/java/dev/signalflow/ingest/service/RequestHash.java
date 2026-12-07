package dev.signalflow.ingest.service;

import dev.signalflow.ingest.dto.LogRequest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

final class RequestHash {
    private RequestHash() {}

    // This encoding is persisted; changing it would make existing keys conflict.
    static String of(LogRequest request) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            update(digest, request.timestamp().toString());
            update(digest, request.service());
            update(digest, request.env());
            update(digest, request.severity());
            update(digest, request.message());
            update(digest, request.traceId());
            update(digest, request.requestId());
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    private static void update(MessageDigest digest, String value) {
        byte[] bytes = value == null ? null : value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes == null ? -1 : bytes.length).array());
        if (bytes != null) {
            digest.update(bytes);
        }
    }
}
