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
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.sdk.pro.producer.EventProducer;
import io.onde.store.crypto.KeyManager;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * LAUNCH.05 scenario 03 — aggregation runtime end-to-end.
 *
 * <p>The original LAUNCH.05 scenario 03 was reduced to invoking the existing
 * {@link AggregationPartialEmissionTest} (F-18 unit-level coverage). That was rightly called out as
 * shortcut: it does not exercise upstream producer chains writing real events through
 * {@link ProducerContext} + {@link EventProducer}, then consumed by the aggregator. This test
 * closes the gap with a minimal aggregator runtime harness:
 *
 * <ol>
 *   <li>Two upstream producer chains ({@code chain-A}, {@code chain-B}) each emit 100 real {@link
 *       OndeEvent}s through the production {@code EventProducer.write().payload(...).send()} path.
 *       Real ProducerContext, real Chronicle Queue persistence, real signing, real CAS commit.
 *   <li>An aggregator wires those two streams via {@link AggregationProducerProcessor}: 2-input
 *       window per correlation key, simple concat handler, {@link DefaultPartialAggregationEmitter}
 *       writing {@code aggregation.partial} lifecycle events to the output chain.
 *   <li>For each correlation key, feed A then B into the aggregator; A emits a partial
 *       (waiting_for=[B]), B emits a completing partial (waiting_for=[]) and the aggregated output
 *       event.
 *   <li>Close and re-open the output chain; iterate every {@link OndeEvent} on it. Assert:
 *       <ul>
 *         <li>chain integrity (parentHash linkage) across the full mixed stream of partial +
 *             aggregated events;
 *         <li>200 partial events (2 per window × 100 windows), schema-hash matching
 *             {@link LifecycleSchemaHashes#AGGREGATION_PARTIAL};
 *         <li>100 aggregated events (1 per window), non-partial schema-hash.
 *       </ul>
 * </ol>
 *
 * <p>Differs from {@code AggregationPartialEmissionTest} in that the inputs are produced by real
 * {@link EventProducer}s rather than synthesised by a test helper. This is the LAUNCH.05 scenario 03
 * acceptance bar: aggregator-in-pipeline-shape, not aggregator-unit.
 */
class AggregationRuntimeE2ETest {

    private static final String INPUT_A = "chain-A";
    private static final String INPUT_B = "chain-B";
    private static final String OUTPUT = "chain-output";
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;
    private static final int SHARD = 0;
    private static final int WINDOWS = 100;

    @TempDir Path tmp;

    private ProducerContext ctxA;
    private ProducerContext ctxB;
    private ProducerContext ctxOutput;
    private EventProducer producerA;
    private EventProducer producerB;
    private EventProducer outputProducer;
    private PartialAggregationStore partialStore;
    private AggregationProducerProcessor processor;
    private KeyPair keyPair;

    @BeforeEach
    void setUp() throws IOException {
        keyPair = new KeyManager().generateKeyPair();
        ctxA =
                ProducerContext.open(
                        tmp.resolve("chain-a"), "producer-A", SHARD, SEGMENT_SIZE, keyPair);
        ctxB =
                ProducerContext.open(
                        tmp.resolve("chain-b"), "producer-B", SHARD, SEGMENT_SIZE, keyPair);
        ctxOutput =
                ProducerContext.open(
                        tmp.resolve("chain-output"), "agg-output", SHARD, SEGMENT_SIZE, keyPair);

        producerA = EventProducer.wrap(ctxA);
        producerB = EventProducer.wrap(ctxB);
        outputProducer = EventProducer.wrap(ctxOutput);

        partialStore = new PartialAggregationStore(tmp.resolve("partial"));

        DefaultPartialAggregationEmitter emitter =
                new DefaultPartialAggregationEmitter(
                        List.of(INPUT_A, INPUT_B),
                        // SAM signature: emit(schemaHash, payload). ProducerContext signature:
                        // writeLifecycleEvent(payload, schemaHash). Swap arg order.
                        (schemaHash, payload) -> ctxOutput.writeLifecycleEvent(payload, schemaHash));

        processor =
                AggregationProducerProcessor.builder()
                        .inputs(List.of(INPUT_A, INPUT_B))
                        .output(OUTPUT)
                        .producer(outputProducer)
                        .partialStore(partialStore, /* ownsStore */ false)
                        .correlationKeyExtractor(
                                event -> new String(event.payload(), StandardCharsets.UTF_8))
                        .handler(
                                inputs -> {
                                    byte[] a = inputs.get(INPUT_A).payload();
                                    byte[] b = inputs.get(INPUT_B).payload();
                                    // Aggregated payload: concatenation with a "+" separator so the
                                    // verifier can spot-check downstream that the aggregator saw
                                    // both inputs.
                                    String concat =
                                            new String(a, StandardCharsets.UTF_8)
                                                    + "+"
                                                    + new String(b, StandardCharsets.UTF_8);
                                    return concat.getBytes(StandardCharsets.UTF_8);
                                })
                        .partialEmitter(emitter)
                        .build();
    }

    @AfterEach
    void tearDown() throws IOException {
        if (processor != null) {
            // No explicit processor close; underlying resources owned by the contexts.
        }
        if (partialStore != null) {
            partialStore.close();
        }
        if (ctxA != null) {
            ctxA.close();
        }
        if (ctxB != null) {
            ctxB.close();
        }
        if (ctxOutput != null) {
            ctxOutput.close();
        }
    }

    @Test
    @DisplayName("aggregator-in-pipeline-shape — 100 correlation windows produce 200 partials + 100 aggregated outputs")
    void aggregatorInPipelineShape() throws Exception {
        // ---------------------------------------------------------------
        // 1) Drive the aggregator with real upstream chain writes.
        // ---------------------------------------------------------------
        for (int i = 0; i < WINDOWS; i++) {
            String correlationKey = "order-" + i;
            byte[] payload = correlationKey.getBytes(StandardCharsets.UTF_8);

            OndeEvent a = producerA.write().payload(payload).send();
            OndeEvent b = producerB.write().payload(payload).send();

            // Feed A first → partial(waiting_for=[B]).
            processor.onInputEvent(INPUT_A, a);
            // Feed B → partial(waiting_for=[]) + aggregated output event.
            processor.onInputEvent(INPUT_B, b);
        }

        // ---------------------------------------------------------------
        // 2) Close the contexts so all writes are flushed + visible to a
        //    fresh open. partialStore stays open until tearDown.
        // ---------------------------------------------------------------
        ctxA.close();
        ctxB.close();
        ctxOutput.close();
        ctxA = null;
        ctxB = null;
        ctxOutput = null;

        // ---------------------------------------------------------------
        // 3) Re-open output chain read-side and walk every event.
        // ---------------------------------------------------------------
        ProducerContext readBack =
                ProducerContext.open(
                        tmp.resolve("chain-output"),
                        "agg-output",
                        SHARD,
                        SEGMENT_SIZE,
                        keyPair);
        try {
            int partialCount = 0;
            int dataCount = 0;
            EventHash expectedParent = EventHash.GENESIS;

            Iterator<OndeEvent> events = readBack.events();
            while (events.hasNext()) {
                OndeEvent event = events.next();

                // Chain integrity: each event's parentHash must equal the prior event's hash.
                // The first event on the chain has parentHash = EventHash.GENESIS.
                assertThat(event.parentHash())
                        .as("chain integrity at event with hash %s", event.hash())
                        .isEqualTo(expectedParent);
                expectedParent = event.hash();

                // Discriminator: lifecycle events carry the AGGREGATION_PARTIAL schema hash.
                if (Arrays.equals(event.schemaHash(), LifecycleSchemaHashes.AGGREGATION_PARTIAL)) {
                    partialCount++;
                } else {
                    dataCount++;
                }
            }

            assertThat(partialCount)
                    .as("expected 2 aggregation.partial events per window × %d windows", WINDOWS)
                    .isEqualTo(WINDOWS * 2);
            assertThat(dataCount)
                    .as("expected 1 aggregated output per window × %d windows", WINDOWS)
                    .isEqualTo(WINDOWS);
        } finally {
            readBack.close();
        }
    }
}
