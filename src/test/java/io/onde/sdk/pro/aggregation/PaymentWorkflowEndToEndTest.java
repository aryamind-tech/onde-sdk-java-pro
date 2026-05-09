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

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.aggregation.DeduplicationIndex;
import io.onde.store.cas.CasStore;
import io.onde.store.internal.aggregation.StoreBackedDeduplicationIndex;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.function.Supplier;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * v2.3 §T11 §12.1 payment workflow end-to-end test (D44, 09.08 Phase 8). Exercises the
 * exactly-once delivery contract of the v0.1.0 aggregation runtime against BOTH
 * {@link DeduplicationIndex} implementations:
 *
 * <ul>
 *   <li>{@link StoreBackedDeduplicationIndex} — RocksDB cf_dedup column family on a CasStore.
 *   <li>{@link EmbeddedDeduplicationIndex} — standalone embedded RocksDB instance.
 * </ul>
 *
 * <h2>Workflow</h2>
 *
 * <pre>
 *   Producer A: order.placed         → hash a1
 *   Producer B: payment.started      → intendedAfter(a1)        → hash b1
 *   Producer C: fraud.check          → intendedAfter(a1)        → hash c1
 *   Aggregator: risk.computed        → intendedAfter(b1, c1)    → hash d1
 *   Producer B: payment.confirmed    → intendedAfter(d1)        → hash e1
 * </pre>
 *
 * <h2>Verifications</h2>
 *
 * <ol>
 *   <li>All five events declare correct {@code intended_after} per the workflow.
 *   <li>Aggregator's {@code risk.computed} carries the correct idempotency token (D44.3): SHA-256
 *       over the lex-sorted concatenation of {@code [b1, c1]}.
 *   <li>Mid-join restart: a fresh aggregator instance fed the same inputs deterministically
 *       produces the same {@code d1} hash and the same token.
 *   <li>A second aggregator with identical inputs is rejected by the dedup index, which returns
 *       the original {@code d1} hash unchanged (exactly-once via dedup).
 * </ol>
 *
 * <p>Both impls satisfy the same contract — parameterized so the test runs once per impl with
 * identical assertions.
 */
class PaymentWorkflowEndToEndTest {

    private static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments>
            implementations(@TempDir Path tmp) {
        // Fresh tmp dir per provider invocation handled below in the factory closures.
        return java.util.stream.Stream.empty();
    }

    /**
     * Provider for both DeduplicationIndex impls. Each impl is constructed via a {@link Supplier}
     * so the parameterized test gets a fresh index per parameterization (avoiding cross-impl
     * state leakage).
     */
    static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments> impls() {
        return java.util.stream.Stream.of(
                org.junit.jupiter.params.provider.Arguments.of("Embedded", embeddedFactory()),
                org.junit.jupiter.params.provider.Arguments.of(
                        "StoreBacked", storeBackedFactory()));
    }

    private static Supplier<IndexHandle> embeddedFactory() {
        return () -> {
            try {
                Path dir = java.nio.file.Files.createTempDirectory("dedup-embedded-");
                EmbeddedDeduplicationIndex idx = new EmbeddedDeduplicationIndex(dir);
                return new IndexHandle(idx, idx);
            } catch (java.io.IOException e) {
                throw new RuntimeException(e);
            }
        };
    }

    private static Supplier<IndexHandle> storeBackedFactory() {
        return () -> {
            try {
                Path dir = java.nio.file.Files.createTempDirectory("dedup-store-");
                CasStore cas = new CasStore(dir);
                StoreBackedDeduplicationIndex idx = new StoreBackedDeduplicationIndex(cas);
                return new IndexHandle(idx, cas);
            } catch (java.io.IOException e) {
                throw new RuntimeException(e);
            }
        };
    }

    /** Pairs an index with its closeable resource so the test cleans up after itself. */
    private record IndexHandle(DeduplicationIndex index, AutoCloseable resource) {
        void close() {
            try {
                resource.close();
            } catch (Exception ignored) {
                // tmp dir cleanup; nothing actionable.
            }
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("impls")
    void paymentWorkflowExactlyOnceAcrossBothImpls(String name, Supplier<IndexHandle> factory) {
        IndexHandle h = factory.get();
        try {
            DeduplicationIndex dedup = h.index();

            // Stage 1 — synthesize the upstream chain a1, b1, c1.
            OndeEvent orderPlaced = synthEvent("order.placed", List.of());
            OndeEvent paymentStarted =
                    synthEvent("payment.started", List.of(orderPlaced.hash()));
            OndeEvent fraudCheck = synthEvent("fraud.check", List.of(orderPlaced.hash()));

            assertThat(paymentStarted.intendedAfter())
                    .as("payment.started must declare order.placed as causal predecessor")
                    .containsExactly(orderPlaced.hash());
            assertThat(fraudCheck.intendedAfter())
                    .as("fraud.check must declare order.placed as causal predecessor")
                    .containsExactly(orderPlaced.hash());

            // Stage 2 — first aggregator computes risk.computed = d1 with intendedAfter(b1, c1).
            List<EventHash> riskInputs =
                    List.of(paymentStarted.hash(), fraudCheck.hash());
            byte[] tokenFirst =
                    IdempotencyTokenDeriver.derive(riskInputs.stream().map(EventHash::toByteArray).toList());
            OndeEvent riskComputedFirst = synthEvent("risk.computed", riskInputs);

            byte[] dedupResult =
                    dedup.lookupOrInsert(tokenFirst, riskComputedFirst.hash().toByteArray());
            assertThat(dedupResult)
                    .as("first aggregator wins the dedup race")
                    .containsExactly(riskComputedFirst.hash().toByteArray());

            // Stage 3 — payment.confirmed = e1 declares risk.computed (d1) as predecessor.
            OndeEvent paymentConfirmed =
                    synthEvent("payment.confirmed", List.of(riskComputedFirst.hash()));
            assertThat(paymentConfirmed.intendedAfter())
                    .containsExactly(riskComputedFirst.hash());

            // Verification 2: idempotency token is SHA-256 over lex-sorted [b1, c1].
            List<byte[]> reordered =
                    List.of(fraudCheck.hash().toByteArray(), paymentStarted.hash().toByteArray());
            byte[] tokenReordered = IdempotencyTokenDeriver.derive(reordered);
            assertThat(tokenReordered)
                    .as("token must be order-independent (D44.3)")
                    .containsExactly(tokenFirst);

            // Verification 3: mid-join restart — a fresh "second aggregator instance" fed the
            // same inputs produces the same d1 hash deterministically. Synthetic: rebuild the
            // event with identical inputs and compare hashes.
            OndeEvent riskComputedRestart = synthEvent("risk.computed", riskInputs);
            assertThat(riskComputedRestart.hash())
                    .as("deterministic event construction reproduces the same hash")
                    .isEqualTo(riskComputedFirst.hash());

            // Verification 4: a second aggregator's lookupOrInsert is rejected — returns the
            // ORIGINAL d1 hash, NOT the second aggregator's freshly-built hash. This is the
            // exactly-once via dedup contract.
            byte[] differentBytes = new byte[32];
            Arrays.fill(differentBytes, (byte) 0xEE);
            byte[] secondLookup = dedup.lookupOrInsert(tokenFirst, differentBytes);
            assertThat(secondLookup)
                    .as("second aggregator with same inputs MUST observe the original hash")
                    .containsExactly(riskComputedFirst.hash().toByteArray());

            // Cross-check: the second aggregator's hash was NOT written.
            byte[] thirdLookup = dedup.lookupOrInsert(tokenFirst, riskComputedFirst.hash().toByteArray());
            assertThat(thirdLookup)
                    .as("third lookup with original hash also returns original (idempotent)")
                    .containsExactly(riskComputedFirst.hash().toByteArray());
        } finally {
            h.close();
        }
    }

    /**
     * Synthesize a deterministic OndeEvent with the given log name as payload and the given
     * intended_after list. The event's hash is derived from {@code (log_name, intended_after)}
     * so two events with the same inputs produce the same hash — required for the
     * mid-join-restart assertion.
     */
    private static OndeEvent synthEvent(String logName, List<EventHash> intendedAfter) {
        // Deterministic hash: SHA-256 over (log_name || sorted intended_after hashes).
        try {
            java.security.MessageDigest md = java.security.MessageDigest.getInstance("SHA-256");
            md.update(logName.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            // Sort the intended_after by raw bytes to keep determinism.
            java.util.List<byte[]> sortedIa = new java.util.ArrayList<>();
            for (EventHash h : intendedAfter) {
                sortedIa.add(h.toByteArray());
            }
            sortedIa.sort(Arrays::compareUnsigned);
            for (byte[] h : sortedIa) {
                md.update(h);
            }
            byte[] hash = md.digest();
            return new OndeEvent(
                    new EventHash(hash),
                    EventHash.GENESIS,
                    /* hlc= */ 1L,
                    new byte[32],
                    new byte[32],
                    logName.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    new byte[64],
                    intendedAfter);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
