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
package io.onde.sdk.pro.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.crypto.KeyFingerprint;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.sdk.EventSigner;
import io.onde.sdk.persistence.ChainHead;
import io.onde.sdk.pro.persistence.internal.EmbeddedChainHeadStore;
import io.onde.sdk.pro.persistence.internal.EmbeddedConsumerCheckpointer;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OndeRuntimeTest {

    private static final byte[] SCHEMA = repeated((byte) 0x77);

    @Test
    void invokeProducerWritesSignedEventChainLinkedToPriorHead(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp);
        OndeEvent first =
                f.runtime.invokeProducer("producer-a", 0, SCHEMA, "payload-1".getBytes());

        // First event has GENESIS as parent.
        assertThat(first.parentHash()).isEqualTo(EventHash.GENESIS);
        assertThat(first.schemaHash()).isEqualTo(SCHEMA);
        assertThat(first.payload()).isEqualTo("payload-1".getBytes());
        assertThat(f.sinkEvents).hasSize(1);

        OndeEvent second =
                f.runtime.invokeProducer("producer-a", 0, SCHEMA, "payload-2".getBytes());
        // Second event chains to first.
        assertThat(second.parentHash()).isEqualTo(first.hash());
        assertThat(f.sinkEvents).hasSize(2);

        // Head store reflects the second event's hash.
        ChainHead headOnDisk = f.headStore.getHead("producer-a", 0).orElseThrow();
        assertThat(headOnDisk.hash()).isEqualTo(second.hash());
        assertThat(headOnDisk.producerSeq()).isEqualTo(2L);
    }

    @Test
    void invokeProducerRecordsMetrics(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp);
        f.runtime.invokeProducer("producer-a", 0, SCHEMA, new byte[] {1});
        f.runtime.invokeProducer("producer-a", 0, SCHEMA, new byte[] {2});

        OndeMetrics.ProducerStats stats = f.runtime.metrics().snapshotProducer("producer-a");
        assertThat(stats.invocations()).isEqualTo(2L);
        assertThat(stats.successes()).isEqualTo(2L);
        assertThat(stats.totalLatencyNanos()).isPositive();
    }

    @Test
    void invokeProducerSurfacesSinkException(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp);
        f.failNextSink.set(true);
        assertThatThrownBy(
                        () -> f.runtime.invokeProducer("producer-a", 0, SCHEMA, new byte[] {1}))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("sink failure");

        // Failure metric recorded as non-success.
        OndeMetrics.ProducerStats stats = f.runtime.metrics().snapshotProducer("producer-a");
        assertThat(stats.invocations()).isEqualTo(1L);
        assertThat(stats.successes()).isZero();
    }

    /** Concurrent producers on the same chain serialise via CAS. */
    @Test
    void concurrentInvocationsLinkChain(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp);
        int threads = 4;
        int eventsPerThread = 25;
        Thread[] workers = new Thread[threads];
        for (int i = 0; i < threads; i++) {
            final int id = i;
            workers[i] =
                    new Thread(
                            () -> {
                                for (int j = 0; j < eventsPerThread; j++) {
                                    try {
                                        f.runtime.invokeProducer(
                                                "shared",
                                                0,
                                                SCHEMA,
                                                ("ev-" + id + "-" + j).getBytes());
                                    } catch (Exception e) {
                                        throw new RuntimeException(e);
                                    }
                                }
                            });
        }
        for (Thread t : workers) t.start();
        for (Thread t : workers) t.join();

        int expected = threads * eventsPerThread;
        assertThat(f.sinkEvents).hasSize(expected);
        ChainHead head = f.headStore.getHead("shared", 0).orElseThrow();
        assertThat(head.producerSeq()).isEqualTo(expected);

        // Walk the sink list and confirm chain linkage.
        List<OndeEvent> sorted = new ArrayList<>(f.sinkEvents);
        sorted.sort((a, b) -> Long.compare(a.hlc(), b.hlc()));
        // Build map of hash → event to verify parent linkage rather than relying on order.
        java.util.Map<EventHash, OndeEvent> byHash = new java.util.HashMap<>();
        for (OndeEvent e : sorted) byHash.put(e.hash(), e);
        // Every parent (except GENESIS) must be present.
        for (OndeEvent e : sorted) {
            if (!e.parentHash().equals(EventHash.GENESIS)) {
                assertThat(byHash).containsKey(e.parentHash());
            }
        }
        // Exactly one event has GENESIS as parent.
        long genesisRoots =
                sorted.stream().filter(e -> e.parentHash().equals(EventHash.GENESIS)).count();
        assertThat(genesisRoots).isEqualTo(1);
    }

    @Test
    void runtimeBuilderRejectsMissingFields(@TempDir Path tmp) {
        assertThatThrownBy(() -> OndeRuntime.builder().build())
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void consumerCheckpointerExposedFromRuntime(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp);
        assertThat(f.runtime.consumerCheckpointer()).isSameAs(f.checkpointer);
    }

    // ---------- D47.1c / D47.4c (F-16 closure, prompt 09.07.1.1) ----------

    @Test
    void emitLifecycleSendsSignedEventToSink(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp);
        byte[] schemaHash = repeated((byte) 0xAA);
        byte[] payload = "lifecycle-payload".getBytes();
        OndeEvent event = f.runtime.emitLifecycle(schemaHash, payload);

        assertThat(f.sinkEvents).contains(event);
        assertThat(event.schemaHash()).isEqualTo(schemaHash);
        assertThat(event.payload()).isEqualTo(payload);
        // Lifecycle events are detached from the data chain at v0.1.0 — parent is GENESIS.
        assertThat(event.parentHash()).isEqualTo(EventHash.GENESIS);
        assertThat(event.producerKeyFingerprint())
                .isEqualTo(f.runtime.producerKeyFingerprint());
        assertThat(event.producerSignature()).isNotEmpty();
    }

    @Test
    void emitLifecycleRejectsWrongLengthSchemaHash(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp);
        assertThatThrownBy(() -> f.runtime.emitLifecycle(new byte[16], "x".getBytes()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("schemaHash must be 32 bytes");
    }

    @Test
    void markProducerRegisteredReturnsTrueOnceThenFalse(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp);
        assertThat(f.runtime.markProducerRegistered("payments")).isTrue();
        assertThat(f.runtime.markProducerRegistered("payments")).isFalse();
        assertThat(f.runtime.markProducerRegistered("orders")).isTrue();
        assertThat(f.runtime.registeredProducerIds()).containsExactlyInAnyOrder("payments", "orders");
    }

    @Test
    void shutdownEmitsProducerSuspendedForEachRegisteredId(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp);
        f.runtime.markProducerRegistered("payments");
        f.runtime.markProducerRegistered("orders");
        int sizeBeforeShutdown = f.sinkEvents.size();

        f.runtime.shutdown();

        // Two suspend events should have landed on the sink (one per registered id), each
        // wrapping a ProducerSuspended payload via the LifecycleEvent envelope.
        java.util.List<OndeEvent> suspendEvents = new java.util.ArrayList<>(f.sinkEvents);
        suspendEvents = suspendEvents.subList(sizeBeforeShutdown, suspendEvents.size());
        assertThat(suspendEvents).hasSize(2);
        byte[] envelopeSchemaHash = f.runtime.lifecycleEnvelopeSchemaHash();
        for (OndeEvent ev : suspendEvents) {
            assertThat(ev.schemaHash()).isEqualTo(envelopeSchemaHash);
            io.onde.protocol.lifecycle.proto.LifecycleEvent envelope =
                    io.onde.protocol.lifecycle.proto.LifecycleEvent.parseFrom(ev.payload());
            assertThat(envelope.hasSuspended()).isTrue();
            assertThat(envelope.getSuspended().getReason()).isEqualTo("SHUTDOWN");
            assertThat(envelope.getSuspended().getProducerId()).isIn("payments", "orders");
        }
    }

    @Test
    void shutdownIsIdempotent(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp);
        f.runtime.markProducerRegistered("payments");
        f.runtime.shutdown();
        int afterFirst = f.sinkEvents.size();
        f.runtime.shutdown();
        assertThat(f.sinkEvents.size()).as("second shutdown is a no-op").isEqualTo(afterFirst);
    }

    @Test
    void closeDelegatesToShutdown(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp);
        f.runtime.markProducerRegistered("payments");
        try (OndeRuntime rt = f.runtime) {
            assertThat(rt.registeredProducerIds()).containsExactly("payments");
        }
        // After close(), the suspend event should be on the sink.
        assertThat(f.sinkEvents.stream()
                        .anyMatch(e -> Arrays.equals(
                                e.schemaHash(), f.runtime.lifecycleEnvelopeSchemaHash())))
                .isTrue();
    }

    // ---------- helpers ----------

    private static final class Fixtures {
        final EmbeddedChainHeadStore headStore;
        final EmbeddedConsumerCheckpointer checkpointer;
        final List<OndeEvent> sinkEvents;
        final java.util.concurrent.atomic.AtomicBoolean failNextSink;
        final OndeRuntime runtime;

        private Fixtures(
                EmbeddedChainHeadStore headStore,
                EmbeddedConsumerCheckpointer checkpointer,
                List<OndeEvent> sinkEvents,
                java.util.concurrent.atomic.AtomicBoolean failNextSink,
                OndeRuntime runtime) {
            this.headStore = headStore;
            this.checkpointer = checkpointer;
            this.sinkEvents = sinkEvents;
            this.failNextSink = failNextSink;
            this.runtime = runtime;
        }

        static Fixtures fresh(Path tmp) throws Exception {
            EmbeddedChainHeadStore head =
                    new EmbeddedChainHeadStore(tmp.resolve("head"));
            EmbeddedConsumerCheckpointer cp =
                    new EmbeddedConsumerCheckpointer(tmp.resolve("cp"));
            List<OndeEvent> events =
                    java.util.Collections.synchronizedList(new ArrayList<>());
            java.util.concurrent.atomic.AtomicBoolean failNext =
                    new java.util.concurrent.atomic.AtomicBoolean(false);
            EventSink sink =
                    e -> {
                        if (failNext.getAndSet(false)) {
                            throw new RuntimeException("sink failure");
                        }
                        events.add(e);
                    };
            KeyPair kp = freshEcdsaKeyPair();
            OndeRuntime rt =
                    OndeRuntime.builder()
                            .chainHeadStore(head)
                            .consumerCheckpointer(cp)
                            .signer(new EventSigner(kp.getPrivate()))
                            .producerKeyFingerprint(KeyFingerprint.fingerprint(kp.getPublic()))
                            .clock(new HybridLogicalClock())
                            .sink(sink)
                            .metrics(new OndeMetrics())
                            .build();
            return new Fixtures(head, cp, events, failNext, rt);
        }
    }

    private static KeyPair freshEcdsaKeyPair() throws Exception {
        KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
        gen.initialize(new ECGenParameterSpec("secp256r1"));
        return gen.generateKeyPair();
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }

    @SuppressWarnings("unused")
    private static void __keepUnused(AtomicInteger ai) {}
}
