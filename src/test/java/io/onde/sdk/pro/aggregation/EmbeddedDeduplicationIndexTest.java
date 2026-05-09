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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class EmbeddedDeduplicationIndexTest {

    private static final byte[] TOKEN_A = repeated((byte) 0xAA);
    private static final byte[] TOKEN_B = repeated((byte) 0xBB);
    private static final byte[] HASH_1 = repeated((byte) 0x11);
    private static final byte[] HASH_2 = repeated((byte) 0x22);

    @Test
    void firstInsertionReturnsOutputHashUnchanged(@TempDir Path tmp) {
        try (EmbeddedDeduplicationIndex idx =
                new EmbeddedDeduplicationIndex(tmp.resolve("dedup"))) {
            byte[] result = idx.lookupOrInsert(TOKEN_A, HASH_1);
            assertThat(result).containsExactly(HASH_1);
        }
    }

    @Test
    void secondInsertionWithDifferentHashReturnsExisting(@TempDir Path tmp) {
        try (EmbeddedDeduplicationIndex idx =
                new EmbeddedDeduplicationIndex(tmp.resolve("dedup"))) {
            idx.lookupOrInsert(TOKEN_A, HASH_1);
            byte[] result = idx.lookupOrInsert(TOKEN_A, HASH_2);
            assertThat(result)
                    .as("second caller must observe the first writer's hash, not its own")
                    .containsExactly(HASH_1);
        }
    }

    @Test
    void differentTokensAreIndependent(@TempDir Path tmp) {
        try (EmbeddedDeduplicationIndex idx =
                new EmbeddedDeduplicationIndex(tmp.resolve("dedup"))) {
            assertThat(idx.lookupOrInsert(TOKEN_A, HASH_1)).containsExactly(HASH_1);
            assertThat(idx.lookupOrInsert(TOKEN_B, HASH_2)).containsExactly(HASH_2);
        }
    }

    @Test
    void durabilityAcrossReopen(@TempDir Path tmp) {
        Path dir = tmp.resolve("dedup");
        try (EmbeddedDeduplicationIndex idx = new EmbeddedDeduplicationIndex(dir)) {
            idx.lookupOrInsert(TOKEN_A, HASH_1);
            idx.flush();
        }
        try (EmbeddedDeduplicationIndex idx = new EmbeddedDeduplicationIndex(dir)) {
            byte[] result = idx.lookupOrInsert(TOKEN_A, HASH_2);
            assertThat(result)
                    .as("entry must survive close/reopen")
                    .containsExactly(HASH_1);
        }
    }

    /**
     * D44.4 — concurrent racing inserts on the same token must produce exactly one writer; every
     * other racer observes the same canonical hash. Atomic check-and-insert is the contract.
     */
    @Test
    void concurrentRacingInsertsResolveToOneWinner(@TempDir Path tmp) throws Exception {
        try (EmbeddedDeduplicationIndex idx =
                new EmbeddedDeduplicationIndex(tmp.resolve("dedup"))) {
            int threads = 16;
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            AtomicReference<byte[]> winner = new AtomicReference<>();
            AtomicInteger writers = new AtomicInteger();
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            try {
                for (int i = 0; i < threads; i++) {
                    byte[] thisHash = new byte[32];
                    Arrays.fill(thisHash, (byte) (i + 1));
                    pool.submit(
                            () -> {
                                try {
                                    start.await();
                                    byte[] result = idx.lookupOrInsert(TOKEN_A, thisHash);
                                    if (Arrays.equals(result, thisHash)) {
                                        writers.incrementAndGet();
                                        winner.compareAndSet(null, thisHash);
                                    }
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                } finally {
                                    done.countDown();
                                }
                            });
                }
                start.countDown();
                assertThat(done.await(15, TimeUnit.SECONDS)).isTrue();
            } finally {
                pool.shutdownNow();
            }
            assertThat(writers.get())
                    .as("exactly one thread must observe 'I am the writer'")
                    .isEqualTo(1);
            assertThat(winner.get()).isNotNull();
            // After the race, every subsequent lookupOrInsert must return the winner's hash.
            byte[] post = idx.lookupOrInsert(TOKEN_A, HASH_2);
            assertThat(post).containsExactly(winner.get());
        }
    }

    /**
     * D44.4 — chain-replay rebuild populates the index from synthesized aggregation outputs.
     * Verifies the rebuild path works against an empty starting index (covering the corruption-
     * recovery scenario).
     */
    @Test
    void rebuildFromChainPopulatesIndex(@TempDir Path tmp) {
        try (EmbeddedDeduplicationIndex idx =
                new EmbeddedDeduplicationIndex(tmp.resolve("dedup"))) {
            byte[] inputHashA = repeated((byte) 0x01);
            byte[] inputHashB = repeated((byte) 0x02);
            byte[] outputHash = repeated((byte) 0x99);
            // Synthesize an aggregation output whose intended_after = [A, B], hash = output.
            OndeEvent aggOutput =
                    new OndeEvent(
                            new EventHash(outputHash),
                            EventHash.GENESIS,
                            /* hlc= */ 1L,
                            new byte[32],
                            new byte[32],
                            "payload".getBytes(),
                            new byte[64],
                            List.of(new EventHash(inputHashA), new EventHash(inputHashB)));

            idx.rebuildFromChain(List.of(aggOutput));

            // Now compute the same token the deriver would produce and verify the index has it.
            byte[] expectedToken =
                    IdempotencyTokenDeriver.derive(List.of(inputHashA, inputHashB));
            byte[] result = idx.lookupOrInsert(expectedToken, repeated((byte) 0xFF));
            assertThat(result)
                    .as("rebuild must have inserted the (token → outputHash) mapping")
                    .containsExactly(outputHash);
        }
    }

    /** Non-aggregation events (empty intended_after) must NOT pollute the dedup index. */
    @Test
    void rebuildSkipsNonAggregationEvents(@TempDir Path tmp) {
        try (EmbeddedDeduplicationIndex idx =
                new EmbeddedDeduplicationIndex(tmp.resolve("dedup"))) {
            OndeEvent regular =
                    new OndeEvent(
                            new EventHash(repeated((byte) 0x55)),
                            EventHash.GENESIS,
                            1L,
                            new byte[32],
                            new byte[32],
                            "payload".getBytes(),
                            new byte[64],
                            List.of());
            idx.rebuildFromChain(List.of(regular));

            // Insert a fresh entry — it should not collide with anything from the regular event.
            byte[] freshToken = repeated((byte) 0xCD);
            byte[] result = idx.lookupOrInsert(freshToken, HASH_1);
            assertThat(result).containsExactly(HASH_1);
        }
    }

    @Test
    void rejectsEmptyToken(@TempDir Path tmp) {
        try (EmbeddedDeduplicationIndex idx =
                new EmbeddedDeduplicationIndex(tmp.resolve("dedup"))) {
            assertThatThrownBy(() -> idx.lookupOrInsert(new byte[0], HASH_1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("idempotencyToken");
        }
    }

    @Test
    void rejectsWrongLengthOutputHash(@TempDir Path tmp) {
        try (EmbeddedDeduplicationIndex idx =
                new EmbeddedDeduplicationIndex(tmp.resolve("dedup"))) {
            assertThatThrownBy(() -> idx.lookupOrInsert(TOKEN_A, new byte[16]))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("outputHash");
        }
    }

    @Test
    void closedIndexRejectsCalls(@TempDir Path tmp) {
        EmbeddedDeduplicationIndex idx =
                new EmbeddedDeduplicationIndex(tmp.resolve("dedup"));
        idx.close();
        assertThatThrownBy(() -> idx.lookupOrInsert(TOKEN_A, HASH_1))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }
}
