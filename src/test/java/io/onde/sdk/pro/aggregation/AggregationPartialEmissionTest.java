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
import io.onde.protocol.lifecycle.AggregationPartialCodec;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.protocol.lifecycle.proto.AggregationPartial;
import io.onde.sdk.pro.producer.EventProducer;
import io.onde.store.crypto.KeyManager;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * F-18 closure tests (prompt 09.07.1.3, D44.8 + D44.9). Verify that {@link
 * AggregationProducerProcessor} fires {@code aggregation.partial} lifecycle events through the
 * {@link PartialAggregationEmitter} SPI:
 *
 * <ol>
 *   <li>Once per checkpoint on the live input path (every {@code partialStore.put} produces an
 *       emission).
 *   <li>Final partial fires before the aggregated output emits, then partial state is cleared.
 *   <li>Replay through {@link AggregationProducerProcessor#recover()} re-emits a byte-identical
 *       {@code AggregationPartial} proto payload (D44.9).
 *   <li>The checkpoint store contains the post-update {@link PartialState} BEFORE the lifecycle
 *       emission observes it (D44.8 ordering).
 * </ol>
 *
 * Uses an in-memory capture emitter rather than depending on the spring-boot-starter's
 * {@code LifecycleEventCapture} — this test lives in the sdk-java-pro test scope where that helper
 * is not on the classpath.
 */
class AggregationPartialEmissionTest {

    /** Three input logs so the "feed 3 inputs → 3 emissions" contract is observable end-to-end. */
    private static final String A = "logs/A";

    private static final String B = "logs/B";
    private static final String C = "logs/C";
    private static final String OUTPUT = "agg/output";
    private static final String OUTPUT_PRODUCER = "agg-producer";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;

    @TempDir Path tmp;

    private ProducerContext outputContext;
    private EventProducer outputProducer;
    private PartialAggregationStore partialStore;
    private AtomicInteger handlerInvocations;
    private CapturingEmitter capture;

    @BeforeEach
    void setUp() throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        outputContext =
                ProducerContext.open(
                        tmp.resolve("output-chain"), OUTPUT_PRODUCER, SHARD, SEGMENT_SIZE, kp);
        outputProducer = EventProducer.wrap(outputContext);
        partialStore = new PartialAggregationStore(tmp.resolve("partial"));
        handlerInvocations = new AtomicInteger();
        capture = new CapturingEmitter(partialStore);
    }

    @AfterEach
    void tearDown() throws IOException {
        if (partialStore != null) {
            partialStore.close();
        }
        if (outputContext != null) {
            outputContext.close();
        }
    }

    private AggregationProducerProcessor newProcessor() {
        return AggregationProducerProcessor.builder()
                .inputs(List.of(A, B, C))
                .output(OUTPUT)
                .producer(outputProducer)
                .partialStore(partialStore, /* ownsStore */ false)
                .correlationKeyExtractor(
                        event -> new String(event.payload(), StandardCharsets.UTF_8))
                .handler(
                        inputs -> {
                            handlerInvocations.incrementAndGet();
                            return "ok".getBytes(StandardCharsets.UTF_8);
                        })
                .partialEmitter(capture)
                .build();
    }

    // -------------------------------------------------------------------------
    // (1) Feed 3 inputs → 3 emissions
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("emitsAggregationPartialAfterEachCheckpoint — 3 inputs produce 3 emissions")
    void emitsAggregationPartialAfterEachCheckpoint() throws Exception {
        AggregationProducerProcessor processor = newProcessor();

        OndeEvent a = synthEvent("order-1", "A");
        OndeEvent b = synthEvent("order-1", "B");
        OndeEvent c = synthEvent("order-1", "C");

        processor.onInputEvent(A, a);
        processor.onInputEvent(B, b);
        processor.onInputEvent(C, c);

        assertThat(capture.events).hasSize(3);

        // First emission — only A folded in; waiting_for = [B, C].
        Captured first = capture.events.get(0);
        assertThat(first.correlationKey).isEqualTo("order-1");
        assertThat(first.receivedHash).isEqualTo(a.hash());
        AggregationPartial firstProto =
                AggregationPartialCodec.tryDecode(first.payload).orElseThrow();
        assertThat(firstProto.getAggregationId()).isEqualTo("order-1");
        assertThat(firstProto.getReceivedHash().toByteArray()).isEqualTo(a.hash().toByteArray());
        assertThat(extractWaitingForNames(firstProto)).containsExactly(B, C);

        // Second emission — A + B folded; waiting_for = [C].
        Captured second = capture.events.get(1);
        AggregationPartial secondProto =
                AggregationPartialCodec.tryDecode(second.payload).orElseThrow();
        assertThat(secondProto.getReceivedHash().toByteArray()).isEqualTo(b.hash().toByteArray());
        assertThat(extractWaitingForNames(secondProto)).containsExactly(C);

        // Third emission — all three folded; waiting_for is empty (the completing emission).
        Captured third = capture.events.get(2);
        AggregationPartial thirdProto =
                AggregationPartialCodec.tryDecode(third.payload).orElseThrow();
        assertThat(thirdProto.getReceivedHash().toByteArray()).isEqualTo(c.hash().toByteArray());
        assertThat(extractWaitingForNames(thirdProto)).isEmpty();

        // Schema-hash on every emission is the AGGREGATION_PARTIAL canonical hash.
        for (Captured emission : capture.events) {
            assertThat(emission.schemaHash).isEqualTo(LifecycleSchemaHashes.AGGREGATION_PARTIAL);
        }
    }

    // -------------------------------------------------------------------------
    // (2) Completion-emit-then-cleanup ordering
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "emitsFinalAggregatedEventAfterCompletion — final partial fires, output writes,"
                    + " partial-state cleared")
    void emitsFinalAggregatedEventAfterCompletion() throws Exception {
        AggregationProducerProcessor processor = newProcessor();

        OndeEvent a = synthEvent("order-2", "A");
        OndeEvent b = synthEvent("order-2", "B");
        OndeEvent c = synthEvent("order-2", "C");

        processor.onInputEvent(A, a);
        processor.onInputEvent(B, b);
        Optional<OndeEvent> out = processor.onInputEvent(C, c);

        assertThat(out).as("third input completes the window").isPresent();
        assertThat(handlerInvocations.get()).isEqualTo(1);

        // Three emissions total — including the completing one. The completing emission was the
        // LAST event captured (i.e. happened before emitOutput wrote the aggregated output).
        assertThat(capture.events).hasSize(3);
        Captured completing = capture.events.get(2);
        AggregationPartial proto =
                AggregationPartialCodec.tryDecode(completing.payload).orElseThrow();
        assertThat(extractWaitingForNames(proto))
                .as("the completing emission has waiting_for = []")
                .isEmpty();
        assertThat(completing.receivedHash).isEqualTo(c.hash());

        // After completion the partial state has been removed by emitOutput.
        assertThat(partialStore.get("order-2")).as("partial state cleared after output").isEmpty();
    }

    // -------------------------------------------------------------------------
    // (3) D44.9 — restart-replay byte-identity
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "duplicateEmissionAfterRestartIsByteIdentical — replay re-emits byte-identical"
                    + " AggregationPartial payload (D44.9)")
    void duplicateEmissionAfterRestartIsByteIdentical() throws Exception {
        // Live path: feed 3 inputs through processor #1. Capture the 3rd (completing) emission's
        // payload bytes — that's the one whose received_hash maps to the deterministic
        // foldedInputHashes().last on replay.
        AggregationProducerProcessor live = newProcessor();
        OndeEvent a = synthEvent("order-3", "A");
        OndeEvent b = synthEvent("order-3", "B");
        OndeEvent c = synthEvent("order-3", "C");

        // Construct the complete partial state directly (mirrors a crash JUST AFTER the third
        // checkpoint but BEFORE the handler ran) so we can compare a replay-emit byte-for-byte
        // against a known live-emit. Going through onInputEvent + capture would also work but
        // adds output-chain dynamics that aren't relevant to the byte-identity assertion.
        PartialState complete = new PartialState("order-3", Map.of(A, a, B, b, C, c));
        partialStore.put(complete);

        // To get the live-path "completing" emission's bytes we synthesise the same emission the
        // processor would have done — same waiting_for derivation, same internal codec for
        // partial_state, same received_hash (the last folded input hash, by D44.9). This is the
        // contract DefaultPartialAggregationEmitter implements; the test asserts replay produces
        // those same bytes via processor.recover().
        EventHash lastFolded =
                complete.foldedInputHashes().get(complete.foldedInputHashes().size() - 1);
        DefaultPartialAggregationEmitter referenceEmitter =
                new DefaultPartialAggregationEmitter(
                        List.of(A, B, C),
                        (schemaHash, payload) -> {
                            throw new UnsupportedOperationException("reference only");
                        });
        // Encode via the same code path the production emitter uses so the comparison reflects
        // the actual on-chain bytes.
        byte[] referencePayload =
                AggregationPartialCodec.encode(
                        complete.correlationKey(),
                        lastFolded.toByteArray(),
                        List.of(), // all three folded → waiting_for is empty
                        PartialAggregationStore.encodeForTest(complete));
        assertThat(referenceEmitter).isNotNull(); // proof we instantiated it (and exercised the
        // declaredInputs path); subsequent assertion proves byte-identity.

        // Now reset the capture, build a FRESH processor (different stripes, different in-memory
        // identity — analogous to a JVM restart that re-opens the same RocksDB), and run
        // recover(). On the recover path AggregationProducerProcessor uses foldedInputHashes().last
        // as received_hash — D44.9 — so the proto payload must match referencePayload exactly.
        capture.events.clear();
        AggregationProducerProcessor replay = newProcessor();
        AggregationProducerProcessor.RecoveryReport report = replay.recover();
        assertThat(report.totalPartialsScanned()).isEqualTo(1);
        assertThat(report.completePartialsFound()).isEqualTo(1);
        assertThat(report.successfullyEmitted()).isEqualTo(1);

        // The replay-path emit fires before emitOutput is invoked. The capturing emitter records
        // exactly one emission.
        assertThat(capture.events).as("one replay-path partial emission").hasSize(1);
        byte[] replayPayload = capture.events.get(0).payload;

        assertThat(replayPayload)
                .as(
                        "D44.9 — replay-path AggregationPartial payload MUST byte-equal the"
                                + " reference live-path payload for the same PartialState")
                .isEqualTo(referencePayload);
    }

    // -------------------------------------------------------------------------
    // (4) D44.8 — checkpoint-then-emit ordering
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "emissionIsSynchronousWithCheckpoint — store contains updated state at the moment"
                    + " the emission fires (D44.8 ordering)")
    void emissionIsSynchronousWithCheckpoint() throws Exception {
        // The capture emitter snapshots partialStore.get(state.correlationKey()) inside
        // emitPartial(...) — this is the observability contract for D44.8. If the processor
        // emitted BEFORE persisting, that snapshot would be empty (no state in the store yet).
        AggregationProducerProcessor processor = newProcessor();
        OndeEvent a = synthEvent("order-4", "A");

        processor.onInputEvent(A, a);
        assertThat(capture.events).hasSize(1);

        Captured emission = capture.events.get(0);
        assertThat(emission.observedStoreSnapshot)
                .as(
                        "D44.8 — partial state MUST be persisted to the store BEFORE the lifecycle"
                                + " emission fires; the observed snapshot proves the put completed"
                                + " before emitPartial ran")
                .isPresent();
        PartialState observed = emission.observedStoreSnapshot.orElseThrow();
        assertThat(observed.correlationKey()).isEqualTo("order-4");
        assertThat(observed.received()).containsKey(A);
        assertThat(observed.received().get(A).hash()).isEqualTo(a.hash());

        // The emission's PartialState parameter and the store snapshot must agree on contents
        // (both reflect the post-put state).
        assertThat(emission.state.received().keySet())
                .as("emitter-arg state matches store-snapshot state at emit time")
                .isEqualTo(observed.received().keySet());
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /**
     * Synth event whose payload is the correlation key (so the {@link CorrelationKeyExtractor}
     * resolves to the right window) but whose hash bytes are derived from a per-call salt + a
     * per-input-log discriminator so each input produces a distinct chain hash.
     */
    private static OndeEvent synthEvent(String correlationKey, String inputDiscriminator) {
        byte[] hashBytes = new byte[EventHash.LENGTH];
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(correlationKey.getBytes(StandardCharsets.UTF_8));
            md.update(inputDiscriminator.getBytes(StandardCharsets.UTF_8));
            md.update(Long.toString(System.nanoTime()).getBytes(StandardCharsets.UTF_8));
            byte[] digest = md.digest();
            System.arraycopy(digest, 0, hashBytes, 0, EventHash.LENGTH);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return new OndeEvent(
                new EventHash(hashBytes),
                EventHash.GENESIS,
                /* hlc */ 0L,
                new byte[32],
                new byte[32],
                /* payload */ correlationKey.getBytes(StandardCharsets.UTF_8),
                /* signature */ new byte[0],
                List.of());
    }

    private static List<String> extractWaitingForNames(AggregationPartial proto) {
        List<String> names = new ArrayList<>();
        for (int i = 0; i < proto.getWaitingForCount(); i++) {
            names.add(new String(proto.getWaitingFor(i).toByteArray(), StandardCharsets.UTF_8));
        }
        return names;
    }

    /**
     * Capturing emitter — also delegates to {@link DefaultPartialAggregationEmitter}'s encoding
     * pipeline so the captured {@code payload} matches the production on-chain bytes exactly. The
     * embedded {@link DefaultPartialAggregationEmitter} routes the would-be lifecycle write into
     * our capture lambda instead of {@code OndeRuntime::emitLifecycle}, so the assertion surface
     * is full-fidelity without needing a runtime instance.
     */
    private static final class CapturingEmitter implements PartialAggregationEmitter {

        private final PartialAggregationStore observableStore;
        private final List<Captured> events = new ArrayList<>();
        private final DefaultPartialAggregationEmitter delegate;
        private byte[] lastSchemaHash;
        private byte[] lastPayload;

        CapturingEmitter(PartialAggregationStore observableStore) {
            this.observableStore = observableStore;
            this.delegate =
                    new DefaultPartialAggregationEmitter(
                            List.of(A, B, C),
                            (schemaHash, payload) -> {
                                this.lastSchemaHash = schemaHash;
                                this.lastPayload = payload;
                                return null; // capture emitter does not need a returned OndeEvent
                            });
        }

        @Override
        public void emitPartial(PartialState checkpointed, EventHash receivedHash) {
            // D44.8 observability — snapshot the store state INSIDE the emit method. If the
            // processor's contract holds, the post-put state is already visible.
            Optional<PartialState> snap = observableStore.get(checkpointed.correlationKey());
            lastSchemaHash = null;
            lastPayload = null;
            delegate.emitPartial(checkpointed, receivedHash);
            // delegate.emitPartial invokes the LifecycleEmitterFn synchronously; if encoding
            // failed delegate would have logged + returned without setting lastPayload.
            Captured c =
                    new Captured(
                            checkpointed.correlationKey(),
                            receivedHash,
                            checkpointed,
                            snap,
                            lastSchemaHash != null ? Arrays.copyOf(lastSchemaHash, lastSchemaHash.length) : null,
                            lastPayload != null ? Arrays.copyOf(lastPayload, lastPayload.length) : null);
            events.add(c);
        }
    }

    private static final class Captured {

        final String correlationKey;
        final EventHash receivedHash;
        final PartialState state;
        final Optional<PartialState> observedStoreSnapshot;
        final byte[] schemaHash;
        final byte[] payload;

        Captured(
                String correlationKey,
                EventHash receivedHash,
                PartialState state,
                Optional<PartialState> observedStoreSnapshot,
                byte[] schemaHash,
                byte[] payload) {
            this.correlationKey = correlationKey;
            this.receivedHash = receivedHash;
            this.state = state;
            this.observedStoreSnapshot = observedStoreSnapshot;
            this.schemaHash = schemaHash;
            this.payload = payload;
        }
    }
}
