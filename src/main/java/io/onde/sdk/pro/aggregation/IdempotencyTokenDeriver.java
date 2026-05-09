/*
 * Copyright (c) 2026 Aryamind SARL. All rights reserved.
 *
 * This file is part of Onde commercial software.
 * Use is governed by the proprietary license at the repository root
 * (see LICENSE file). Commercial license terms apply.
 *
 * Unauthorized copying, distribution, modification, or use of this
 * file, via any medium, is strictly prohibited.
 */
package io.onde.sdk.pro.aggregation;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * Derives the deterministic idempotency token for an {@code @OndeAggregationProducer} output
 * event from its set of input event hashes (D44.3, prompt 09.08).
 *
 * <pre>
 *   idempotencyToken = SHA-256(input_hash_1 || input_hash_2 || ... || input_hash_N)
 * </pre>
 *
 * <p>Input hashes are lex-sorted (32-byte big-endian comparison) before concatenation.
 * Determinism is mandatory: an aggregator restarting mid-join MUST produce the same token
 * regardless of input arrival order. Insertion-order tokens would make exactly-once delivery
 * impossible across restarts.
 *
 * <p>This class is a stateless utility; all methods are pure functions of their inputs.
 */
public final class IdempotencyTokenDeriver {

    /** Length of a SHA-256 digest in bytes. */
    public static final int HASH_LENGTH = 32;

    private IdempotencyTokenDeriver() {
        // utility class — not instantiable
    }

    /**
     * Compute the idempotency token over {@code inputHashes}. Sorts the inputs (lex / byte-wise)
     * and SHA-256s the concatenation. The original list is not mutated; a defensive copy is
     * sorted internally.
     *
     * @param inputHashes 1+ chain hashes of input events; each MUST be exactly 32 bytes
     * @return 32-byte token
     * @throws NullPointerException if {@code inputHashes} is null or any element is null
     * @throws IllegalArgumentException if {@code inputHashes} is empty or any element is not
     *     32 bytes
     */
    public static byte[] derive(List<byte[]> inputHashes) {
        Objects.requireNonNull(inputHashes, "inputHashes");
        if (inputHashes.isEmpty()) {
            throw new IllegalArgumentException("inputHashes must not be empty");
        }
        // Defensive copy — we mutate (sort) below; never the caller's list.
        List<byte[]> sorted = new ArrayList<>(inputHashes.size());
        for (int i = 0; i < inputHashes.size(); i++) {
            byte[] h = inputHashes.get(i);
            Objects.requireNonNull(h, "inputHashes[" + i + "]");
            if (h.length != HASH_LENGTH) {
                throw new IllegalArgumentException(
                        "inputHashes["
                                + i
                                + "] must be "
                                + HASH_LENGTH
                                + " bytes, got "
                                + h.length);
            }
            sorted.add(h.clone());
        }
        sorted.sort(BYTEWISE_COMPARATOR);

        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            for (byte[] h : sorted) {
                sha256.update(h);
            }
            return sha256.digest();
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is mandated by every JRE.
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /**
     * Lex-comparator for byte arrays. Treats each byte as unsigned (0..255) so the ordering
     * matches a big-endian integer interpretation of the digest bytes.
     */
    static final Comparator<byte[]> BYTEWISE_COMPARATOR = Arrays::compareUnsigned;
}
