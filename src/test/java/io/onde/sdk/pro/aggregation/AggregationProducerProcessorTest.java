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
import io.onde.sdk.pro.producer.EventProducer;
import io.onde.store.crypto.KeyManager;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.MessageDigest;
import java.util.Iterator;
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
 * Acceptance tests for prompt 03.03 — {@link AggregationProducerProcessor}. Drives the four
 * scenarios from the prompt:
 *
 * <ol>
 *   <li>Normal path — both inputs arrive, output written.
 *   <li>Crash between receiving last input and writing output — restart, output written exactly
 *       once.
 *   <li>Crash after writing output — restart, dedup detects, no duplicate.
 *   <li>Inputs arrive out of order — correct aggregation happens when both present.
 * </ol>
 *
 * Input events are synthesised directly as {@link OndeEvent} records so the tests don't depend on
 * upstream producer infrastructure; the unit under test is the join + idempotency-token + dedup
 * wiring, which only inspects {@code hash()} and the payload bytes carried by the input record.
 */
class AggregationProducerProcessorTest {

    private static final String FRAUD = "fraud/checks";
    private static final String PAYMENT = "payments/starts";
    private static final String OUTPUT = "risk/scores";

    private static final String OUTPUT_PRODUCER = "risk-aggregator";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;

    @TempDir Path tmp;

    private ProducerContext outputContext;
    private EventProducer outputProducer;
    private PartialAggregationStore partialStore;
    private AtomicInteger handlerInvocations;

    @BeforeEach
    void setUp() throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        outputContext =
                ProducerContext.open(
                        tmp.resolve("output-chain"), OUTPUT_PRODUCER, SHARD, SEGMENT_SIZE, kp);
        outputProducer = EventProducer.wrap(outputContext);
        partialStore = new PartialAggregationStore(tmp.resolve("partial"));
        handlerInvocations = new AtomicInteger();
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
                .inputs(List.of(FRAUD, PAYMENT))
                .output(OUTPUT)
                .producer(outputProducer)
                .partialStore(partialStore, /* ownsStore */ false)
                .correlationKeyExtractor(
                        // Test convention: payload is the correlation key as UTF-8.
                        event -> new String(event.payload(), StandardCharsets.UTF_8))
                .handler(
                        inputs -> {
                            handlerInvocations.incrementAndGet();
                            // Compose a deterministic output payload from the inputs so the
                            // dedup-token guarantee is observable.
                            String fraudKey =
                                    new String(inputs.get(FRAUD).payload(), StandardCharsets.UTF_8);
                            String paymentKey =
                                    new String(
                                            inputs.get(PAYMENT).payload(), StandardCharsets.UTF_8);
                            return ("risk:" + fraudKey + ":" + paymentKey)
                                    .getBytes(StandardCharsets.UTF_8);
                        })
                .build();
    }

    // -------------------------------------------------------------------------
    // (1) Normal path
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("normal path — both inputs arrive, output written with intendedAfter = inputs")
    void normalPath() throws Exception {
        AggregationProducerProcessor processor = newProcessor();

        OndeEvent fraud = synthEvent("order-1");
        OndeEvent payment = synthEvent("order-1");

        // First input — partial state, no output yet.
        Optional<OndeEvent> r1 = processor.onInputEvent(FRAUD, fraud);
        assertThat(r1).as("only one input received — output not yet ready").isEmpty();
        assertThat(partialStore.get("order-1"))
                .as("partial state must be persisted after the first input")
                .isPresent();
        assertThat(handlerInvocations.get())
                .as("handler must NOT be invoked while inputs are incomplete")
                .isZero();

        // Second input — both received, output written.
        Optional<OndeEvent> r2 = processor.onInputEvent(PAYMENT, payment);
        assertThat(r2).as("both inputs received — output must be produced").isPresent();
        OndeEvent output = r2.orElseThrow();

        assertThat(handlerInvocations.get()).isEqualTo(1);
        assertThat(output.intendedAfter())
                .as("output's intendedAfter must include both input hashes")
                .containsExactlyInAnyOrder(fraud.hash(), payment.hash());
        assertThat(partialStore.get("order-1"))
                .as("partial state must be cleared once the output is durable")
                .isEmpty();
    }

    // -------------------------------------------------------------------------
    // (2) Crash between receiving last input and writing output
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("crash before output write — recover() emits the missing output exactly once")
    void crashBeforeOutputWrite() throws Exception {
        OndeEvent fraud = synthEvent("order-2");
        OndeEvent payment = synthEvent("order-2");

        // Simulate the pre-crash state: complete partial in RocksDB, no output written yet.
        partialStore.put(new PartialState("order-2", Map.of(FRAUD, fraud, PAYMENT, payment)));
        assertThat(countOutputEvents()).as("no output should exist yet").isZero();

        // Boot a fresh processor — partial state survives via RocksDB.
        AggregationProducerProcessor processor = newProcessor();
        AggregationProducerProcessor.RecoveryReport firstReport = processor.recover();

        assertThat(firstReport.totalPartialsScanned()).isEqualTo(1);
        assertThat(firstReport.completePartialsFound()).isEqualTo(1);
        assertThat(firstReport.successfullyEmitted()).isEqualTo(1);
        assertThat(firstReport.failures()).isEmpty();

        assertThat(handlerInvocations.get())
                .as("recover() must invoke the handler for the complete window")
                .isEqualTo(1);
        assertThat(countOutputEvents())
                .as("recover() must write the missing output exactly once")
                .isEqualTo(1);
        assertThat(partialStore.get("order-2"))
                .as("partial state must be cleared after successful recovery")
                .isEmpty();

        // A subsequent recover() is a no-op — partial state is gone.
        AggregationProducerProcessor.RecoveryReport secondReport = processor.recover();
        assertThat(secondReport.totalPartialsScanned()).isZero();
        assertThat(handlerInvocations.get()).as("second recover() is a no-op").isEqualTo(1);
        assertThat(countOutputEvents()).isEqualTo(1);
    }

    // -------------------------------------------------------------------------
    // (3) Crash AFTER writing output — dedup absorbs duplicate
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("crash after output write — dedup detects, no duplicate written")
    void crashAfterOutputWrite() throws Exception {
        OndeEvent fraud = synthEvent("order-3");
        OndeEvent payment = synthEvent("order-3");

        // Pre-write the output with the same idempotency token the processor would derive.
        // This models: output landed, processor crashed before partial-state cleanup.
        byte[] expectedToken =
                AggregationProducerProcessor.computeIdempotencyToken(
                        List.of(fraud.hash(), payment.hash()));
        byte[] payload = "risk:order-3:order-3".getBytes(StandardCharsets.UTF_8);
        OndeEvent priorOutput =
                outputProducer
                        .write()
                        .payload(payload)
                        .idempotencyToken(expectedToken)
                        .intendedAfter(fraud.hash(), payment.hash())
                        .send();
        assertThat(countOutputEvents())
                .as("the simulated pre-crash output should be exactly one event")
                .isEqualTo(1);

        // Stale partial state remains in RocksDB — the crash happened between the write and the
        // partial-state cleanup.
        partialStore.put(new PartialState("order-3", Map.of(FRAUD, fraud, PAYMENT, payment)));

        AggregationProducerProcessor processor = newProcessor();
        AggregationProducerProcessor.RecoveryReport report = processor.recover();
        assertThat(report.successfullyEmitted())
                .as("recover() reports success even when dedup absorbs the duplicate")
                .isEqualTo(1);
        assertThat(report.failures()).isEmpty();

        // Handler IS re-invoked (processor doesn't know dedup will hit until it tries the write),
        // but the producer's dedup index ensures no second event lands on the chain. The whole
        // point of T12: same inputs → same token → dedup → same returned hash.
        assertThat(handlerInvocations.get())
                .as("handler is re-invoked on recovery — that's normal; dedup catches the dup")
                .isEqualTo(1);
        assertThat(countOutputEvents())
                .as("dedup must prevent a duplicate output from landing on the chain")
                .isEqualTo(1);
        assertThat(partialStore.get("order-3"))
                .as("partial state must be cleared even when dedup absorbed the write")
                .isEmpty();

        // Independent verification — the surviving output really is the prior one.
        OndeEvent latestOutput = lastOutputEvent();
        assertThat(latestOutput.hash())
                .as("dedup must surface the original event's hash unchanged")
                .isEqualTo(priorOutput.hash());
    }

    // -------------------------------------------------------------------------
    // (4) Out-of-order inputs
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("out-of-order inputs — payment before fraud — output still written correctly")
    void outOfOrderInputs() throws Exception {
        AggregationProducerProcessor processor = newProcessor();

        OndeEvent fraud = synthEvent("order-4");
        OndeEvent payment = synthEvent("order-4");

        // Payment first.
        Optional<OndeEvent> r1 = processor.onInputEvent(PAYMENT, payment);
        assertThat(r1).isEmpty();

        // Fraud second.
        Optional<OndeEvent> r2 = processor.onInputEvent(FRAUD, fraud);
        assertThat(r2).isPresent();
        OndeEvent output = r2.orElseThrow();

        assertThat(handlerInvocations.get()).isEqualTo(1);
        assertThat(output.intendedAfter())
                .as("intendedAfter must contain both inputs regardless of arrival order")
                .containsExactlyInAnyOrder(fraud.hash(), payment.hash());

        // Re-running the same window with the same inputs in the OPPOSITE order on a fresh
        // partial store should produce the same idempotency token. This is the core T12
        // guarantee — the token is order-independent.
        byte[] tokenA =
                AggregationProducerProcessor.computeIdempotencyToken(
                        List.of(fraud.hash(), payment.hash()));
        byte[] tokenB =
                AggregationProducerProcessor.computeIdempotencyToken(
                        List.of(payment.hash(), fraud.hash()));
        assertThat(tokenA).as("idempotency token must be order-independent").isEqualTo(tokenB);
    }

    // -------------------------------------------------------------------------
    // Bonus — guard against the codec drifting
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("idempotency token derivation matches the spec — SHA-256 of sorted hashes")
    void idempotencyTokenMatchesSpec() throws Exception {
        OndeEvent a = synthEvent("alpha");
        OndeEvent b = synthEvent("beta");

        byte[] computed =
                AggregationProducerProcessor.computeIdempotencyToken(List.of(a.hash(), b.hash()));

        // Expected: SHA-256 over the concatenation of the lex-sorted raw hash bytes.
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        byte[] aBytes = a.hash().toByteArray();
        byte[] bBytes = b.hash().toByteArray();
        if (compareBytes(aBytes, bBytes) <= 0) {
            md.update(aBytes);
            md.update(bBytes);
        } else {
            md.update(bBytes);
            md.update(aBytes);
        }
        byte[] expected = md.digest();

        assertThat(computed).isEqualTo(expected);
    }

    // -------------------------------------------------------------------------
    // (5) Audit-fix coverage — recover() fail-isolation (audit fix 3.7)
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "recover() continues after a per-partial failure — surviving partials still emit, and"
                    + " the failure is reported in the RecoveryReport (audit fix 3.7)")
    void recoverContinuesAfterPartialFailure() throws Exception {
        // Three complete partials; the second one's handler will throw. Pre-fix, the throw
        // propagated and the third partial never got a chance to emit. Post-fix, recover()
        // isolates per partial and surfaces the failure via the report.
        OndeEvent fraudA = synthEvent("order-A");
        OndeEvent paymentA = synthEvent("order-A");
        OndeEvent fraudBoom = synthEvent("order-BOOM");
        OndeEvent paymentBoom = synthEvent("order-BOOM");
        OndeEvent fraudC = synthEvent("order-C");
        OndeEvent paymentC = synthEvent("order-C");

        partialStore.put(new PartialState("order-A", Map.of(FRAUD, fraudA, PAYMENT, paymentA)));
        partialStore.put(
                new PartialState("order-BOOM", Map.of(FRAUD, fraudBoom, PAYMENT, paymentBoom)));
        partialStore.put(new PartialState("order-C", Map.of(FRAUD, fraudC, PAYMENT, paymentC)));

        java.util.concurrent.atomic.AtomicInteger throwingHandlerCalls =
                new java.util.concurrent.atomic.AtomicInteger();
        AggregationProducerProcessor processor =
                AggregationProducerProcessor.builder()
                        .inputs(List.of(FRAUD, PAYMENT))
                        .output(OUTPUT)
                        .producer(outputProducer)
                        .partialStore(partialStore, /* ownsStore */ false)
                        .correlationKeyExtractor(
                                event -> new String(event.payload(), StandardCharsets.UTF_8))
                        .handler(
                                inputs -> {
                                    throwingHandlerCalls.incrementAndGet();
                                    String key =
                                            new String(
                                                    inputs.get(FRAUD).payload(),
                                                    StandardCharsets.UTF_8);
                                    if ("order-BOOM".equals(key)) {
                                        throw new RuntimeException("simulated handler failure");
                                    }
                                    return ("ok:" + key).getBytes(StandardCharsets.UTF_8);
                                })
                        .build();

        AggregationProducerProcessor.RecoveryReport report = processor.recover();

        assertThat(report.totalPartialsScanned())
                .as("recover() must scan every persisted partial regardless of failures")
                .isEqualTo(3);
        assertThat(report.completePartialsFound()).isEqualTo(3);
        assertThat(report.successfullyEmitted())
                .as("two of three partials emit successfully despite the middle one failing")
                .isEqualTo(2);
        assertThat(report.failures())
                .as("the failed partial surfaces with its correlation key + cause")
                .hasSize(1);
        AggregationProducerProcessor.RecoveryFailure failure = report.failures().get(0);
        assertThat(failure.correlationKey()).isEqualTo("order-BOOM");
        assertThat(failure.cause()).isInstanceOf(RuntimeException.class);
        assertThat(failure.reason()).contains("simulated handler failure");

        // Two output events on the chain (order-A + order-C); order-BOOM's partial is retained
        // for the next recover() attempt.
        assertThat(countOutputEvents())
                .as("only the successful partials write to the output chain")
                .isEqualTo(2L);
        assertThat(partialStore.get("order-A"))
                .as("order-A's partial state was cleared on success")
                .isEmpty();
        assertThat(partialStore.get("order-C"))
                .as("order-C's partial state was cleared on success")
                .isEmpty();
        assertThat(partialStore.get("order-BOOM"))
                .as("order-BOOM's partial state must be RETAINED so the next recover() can retry")
                .isPresent();
        assertThat(throwingHandlerCalls.get())
                .as("handler was invoked exactly once per complete partial")
                .isEqualTo(3);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /**
     * Synthesise an {@link OndeEvent} whose payload is the correlation key as UTF-8 and whose hash
     * is derived from a label so each call produces a distinct event. Other fields carry
     * placeholder values — the processor only reads {@code hash()}, {@code payload()}, and {@code
     * intendedAfter()}, so the synthetic event is faithful where it matters.
     */
    private static OndeEvent synthEvent(String correlationKey) {
        byte[] hashBytes = new byte[EventHash.LENGTH];
        // Mix the correlation key with a per-call salt so two events for the same window get
        // distinct hashes — otherwise the input map collapses both arrivals into one slot.
        byte[] salt = Long.toString(System.nanoTime()).getBytes(StandardCharsets.UTF_8);
        byte[] keyBytes = correlationKey.getBytes(StandardCharsets.UTF_8);
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(keyBytes);
            md.update(salt);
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
                /* payload */ keyBytes,
                /* signature */ new byte[0],
                List.of());
    }

    private long countOutputEvents() {
        long n = 0;
        for (Iterator<OndeEvent> it = outputContext.events(); it.hasNext(); ) {
            it.next();
            n++;
        }
        return n;
    }

    private OndeEvent lastOutputEvent() {
        OndeEvent last = null;
        for (Iterator<OndeEvent> it = outputContext.events(); it.hasNext(); ) {
            last = it.next();
        }
        return last;
    }

    private static int compareBytes(byte[] a, byte[] b) {
        int n = Math.min(a.length, b.length);
        for (int i = 0; i < n; i++) {
            int diff = (a[i] & 0xff) - (b[i] & 0xff);
            if (diff != 0) {
                return diff;
            }
        }
        return a.length - b.length;
    }
}
