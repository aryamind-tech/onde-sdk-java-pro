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
package io.onde.sdk.pro.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.annotations.Ordering;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * D44.7 — dispatch correctness per ordering mode. CHAIN mode delivers in arrival order;
 * CAUSAL mode buffers until predecessors arrive, then releases in causal order; AGGREGATION
 * is rejected at the dispatcher level (handled by AggregationProducerProcessor instead).
 */
class ConsumerDispatcherTest {

    @Test
    void chainModeDeliversInArrivalOrder() {
        List<OndeEvent> received = new ArrayList<>();
        ConsumerDispatcher dispatcher = ConsumerDispatcher.chain(received::add);

        OndeEvent a = event(0xA1, List.of());
        OndeEvent b = event(0xB2, List.of());
        OndeEvent c = event(0xC3, List.of());

        dispatcher.onEvent(a);
        dispatcher.onEvent(b);
        dispatcher.onEvent(c);

        assertThat(received).containsExactly(a, b, c);
    }

    @Test
    void chainModeIgnoresIntendedAfter() {
        List<OndeEvent> received = new ArrayList<>();
        ConsumerDispatcher dispatcher = ConsumerDispatcher.chain(received::add);

        // Even though b declares dependency on c (which arrives later), CHAIN mode delivers
        // events in arrival order — the per-producer HARD ordering guarantee assumes the source
        // log is already chain-ordered, so the dispatcher trusts arrival order.
        OndeEvent b = event(0xB2, List.of(repeated((byte) 0xC3)));
        OndeEvent c = event(0xC3, List.of());

        dispatcher.onEvent(b);
        dispatcher.onEvent(c);

        assertThat(received).containsExactly(b, c);
    }

    @Test
    void causalModeReleasesEventsAfterPredecessorArrives() {
        List<OndeEvent> received = new ArrayList<>();
        ReorderBuffer buffer = CaffeineReorderBuffer.builder().build();
        ConsumerDispatcher dispatcher = ConsumerDispatcher.causal(received::add, buffer);

        // Event a depends on b; arrives first. b arrives second. Causal order should be b then a.
        byte[] bHash = repeated((byte) 0xB2);
        OndeEvent a = event(0xA1, List.of(bHash));
        OndeEvent b = event(0xB2, List.of());

        dispatcher.onEvent(a); // parked (waiting for b)
        assertThat(received).as("a parked until b arrives").isEmpty();

        dispatcher.onEvent(b); // delivered + drains a

        assertThat(received).containsExactly(b, a);
    }

    @Test
    void causalModeDeliversInCausalOrderEvenWhenPredecessorsArriveOutOfOrder() {
        List<OndeEvent> received = new ArrayList<>();
        ReorderBuffer buffer = CaffeineReorderBuffer.builder().build();
        ConsumerDispatcher dispatcher = ConsumerDispatcher.causal(received::add, buffer);

        // Three-event chain: a → b → c. They arrive in reverse order.
        byte[] aHash = repeated((byte) 0xA1);
        byte[] bHash = repeated((byte) 0xB2);
        OndeEvent a = event(0xA1, List.of());
        OndeEvent b = event(0xB2, List.of(aHash));
        OndeEvent c = event(0xC3, List.of(bHash));

        dispatcher.onEvent(c); // parked
        dispatcher.onEvent(b); // parked (a not yet)
        dispatcher.onEvent(a); // delivered, then b unblocks, then c unblocks

        assertThat(received).containsExactly(a, b, c);
    }

    @Test
    void causalModeDeliversIndependentEventsImmediately() {
        List<OndeEvent> received = new ArrayList<>();
        ReorderBuffer buffer = CaffeineReorderBuffer.builder().build();
        ConsumerDispatcher dispatcher = ConsumerDispatcher.causal(received::add, buffer);

        // No intended_after — should deliver immediately.
        OndeEvent a = event(0xA1, List.of());
        dispatcher.onEvent(a);

        assertThat(received).containsExactly(a);
    }

    @Test
    void aggregationModeRejectsDirectDispatchAtConstruction() {
        // The dispatcher's static factories don't expose AGGREGATION — it's handled by
        // AggregationProducerProcessor instead. This test asserts that the routing contract
        // documents the intent: even if a caller manufactures an AGGREGATION-mode dispatcher
        // via reflection or a future overload, onEvent() throws.
        ConsumerDispatcher rogue =
                aggregationViaReflection(events -> {}, CaffeineReorderBuffer.builder().build());
        assertThatThrownBy(() -> rogue.onEvent(event(0xA1, List.of())))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("AGGREGATION");
    }

    /**
     * Manufacture an AGGREGATION-mode dispatcher to exercise the contract that onEvent() rejects
     * it. The static factories deliberately do not expose this path; this test reaches the
     * private constructor via the package-private internals.
     */
    private static ConsumerDispatcher aggregationViaReflection(
            java.util.function.Consumer<OndeEvent> handler, ReorderBuffer buffer) {
        try {
            // The 09.11 (D47.2) extension grew the private constructor from 3 args to 7
            // (checkpointer, consumerId, producerId, errorReporter added as nullable trailing
            // params). Test passes nulls for the new params to keep the rogue-AGGREGATION
            // assertion focused on the routing contract, unchanged.
            java.lang.reflect.Constructor<ConsumerDispatcher> ctor =
                    ConsumerDispatcher.class.getDeclaredConstructor(
                            Ordering.class,
                            java.util.function.Consumer.class,
                            ReorderBuffer.class,
                            io.onde.sdk.persistence.ConsumerCheckpointer.class,
                            String.class,
                            String.class,
                            java.util.function.BiConsumer.class);
            ctor.setAccessible(true);
            return ctor.newInstance(
                    Ordering.AGGREGATION, handler, buffer, null, null, null, null);
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    void chainFactoryProducesChainOrdering() {
        ConsumerDispatcher d = ConsumerDispatcher.chain(e -> {});
        assertThat(d.ordering()).isEqualTo(Ordering.CHAIN);
    }

    @Test
    void causalFactoryProducesCausalOrdering() {
        ConsumerDispatcher d =
                ConsumerDispatcher.causal(e -> {}, CaffeineReorderBuffer.builder().build());
        assertThat(d.ordering()).isEqualTo(Ordering.CAUSAL);
    }

    // ---------- D47.2 extensions: checkpointing + error reporter ----------

    @Test
    void chainModeRecordsCheckpointAfterEachDelivery() {
        java.util.Map<String, io.onde.sdk.persistence.ChainHead> recorded = new java.util.HashMap<>();
        io.onde.sdk.persistence.ConsumerCheckpointer cp =
                new io.onde.sdk.persistence.ConsumerCheckpointer() {
                    @Override
                    public java.util.Optional<io.onde.sdk.persistence.ChainHead> getCheckpoint(
                            String c, String p) {
                        return java.util.Optional.ofNullable(recorded.get(c + "/" + p));
                    }

                    @Override
                    public void recordCheckpoint(
                            String c,
                            String p,
                            io.onde.sdk.persistence.ChainHead pos) {
                        recorded.put(c + "/" + p, pos);
                    }
                };
        List<OndeEvent> received = new ArrayList<>();
        ConsumerDispatcher d =
                ConsumerDispatcher.chain(received::add).withCheckpointing("c1", "p1", cp);

        OndeEvent a = event(0xA0, List.of());
        OndeEvent b = event(0xB0, List.of());
        d.onEvent(a);
        d.onEvent(b);

        assertThat(received).containsExactly(a, b);
        assertThat(cp.getCheckpoint("c1", "p1").orElseThrow().hash()).isEqualTo(b.hash());
    }

    @Test
    void chainModeErrorReporterInvokedOnHandlerException() {
        java.util.List<Throwable> reportedErrors = new java.util.ArrayList<>();
        java.util.List<OndeEvent> reportedEvents = new java.util.ArrayList<>();
        ConsumerDispatcher d =
                ConsumerDispatcher.chain(
                                e -> {
                                    throw new IllegalStateException("boom");
                                })
                        .withErrorReporter(
                                (event, t) -> {
                                    reportedEvents.add(event);
                                    reportedErrors.add(t);
                                });

        OndeEvent a = event(0xA0, List.of());
        assertThatThrownBy(() -> d.onEvent(a))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("boom");
        assertThat(reportedEvents).hasSize(1).containsExactly(a);
        assertThat(reportedErrors).hasSize(1);
        assertThat(reportedErrors.get(0)).hasMessageContaining("boom");
    }

    @Test
    void chainModeNoCheckpointAfterFailedDelivery() {
        java.util.Map<String, io.onde.sdk.persistence.ChainHead> recorded = new java.util.HashMap<>();
        io.onde.sdk.persistence.ConsumerCheckpointer cp =
                new io.onde.sdk.persistence.ConsumerCheckpointer() {
                    @Override
                    public java.util.Optional<io.onde.sdk.persistence.ChainHead> getCheckpoint(
                            String c, String p) {
                        return java.util.Optional.ofNullable(recorded.get(c + "/" + p));
                    }

                    @Override
                    public void recordCheckpoint(
                            String c,
                            String p,
                            io.onde.sdk.persistence.ChainHead pos) {
                        recorded.put(c + "/" + p, pos);
                    }
                };
        ConsumerDispatcher d =
                ConsumerDispatcher.chain(
                                e -> {
                                    throw new IllegalStateException("boom");
                                })
                        .withCheckpointing("c", "p", cp)
                        .withErrorReporter((event, t) -> {});

        assertThatThrownBy(() -> d.onEvent(event(0xA0, List.of())))
                .isInstanceOf(IllegalStateException.class);
        // Checkpoint NOT advanced because handler threw — D47.2 contract.
        assertThat(cp.getCheckpoint("c", "p")).isEmpty();
    }

    // ---------- D47.2c (F-16 closure, prompt 09.07.1.1) — halt-and-emit ----------

    @Test
    void halterAfterFirstErrorBlocksSubsequentDeliveries() {
        java.util.concurrent.atomic.AtomicInteger invocations =
                new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger reporterCalls =
                new java.util.concurrent.atomic.AtomicInteger();
        ConsumerDispatcher d =
                ConsumerDispatcher.chain(
                                e -> {
                                    invocations.incrementAndGet();
                                    throw new IllegalStateException("first failure");
                                })
                        .withErrorReporter((event, t) -> reporterCalls.incrementAndGet());

        // First delivery — handler runs, throws, reporter fires, dispatcher halts.
        assertThatThrownBy(() -> d.onEvent(event(0xA0, List.of())))
                .isInstanceOf(IllegalStateException.class);
        assertThat(invocations.get()).isEqualTo(1);
        assertThat(reporterCalls.get()).isEqualTo(1);
        assertThat(d.isHalted()).isTrue();

        // Second + third deliveries — halted; handler must NOT run, reporter must NOT fire,
        // and onEvent must return normally without throwing (no surprise re-throw of the
        // historical failure).
        d.onEvent(event(0xB0, List.of()));
        d.onEvent(event(0xC0, List.of()));
        assertThat(invocations.get()).as("handler invoked exactly once after halt").isEqualTo(1);
        assertThat(reporterCalls.get()).as("reporter fired exactly once after halt").isEqualTo(1);
    }

    @Test
    void halterDoesNotApplyBeforeFirstError() {
        // A dispatcher that has not yet seen an error stays unhalted. Sanity test for the
        // halt-as-default-false invariant.
        ConsumerDispatcher d = ConsumerDispatcher.chain(e -> {});
        assertThat(d.isHalted()).isFalse();
        d.onEvent(event(0xA0, List.of()));
        assertThat(d.isHalted()).as("successful delivery does NOT halt the dispatcher").isFalse();
    }

    @Test
    void haltSurvivesReporterException() {
        // Reporter itself throws — dispatcher MUST still halt so the next onEvent no-ops.
        java.util.concurrent.atomic.AtomicInteger invocations =
                new java.util.concurrent.atomic.AtomicInteger();
        ConsumerDispatcher d =
                ConsumerDispatcher.chain(
                                e -> {
                                    invocations.incrementAndGet();
                                    throw new IllegalStateException("handler boom");
                                })
                        .withErrorReporter(
                                (event, t) -> {
                                    throw new RuntimeException("reporter boom");
                                });

        assertThatThrownBy(() -> d.onEvent(event(0xA0, List.of())))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("handler boom");
        assertThat(d.isHalted()).isTrue();

        d.onEvent(event(0xB0, List.of()));
        assertThat(invocations.get()).as("post-halt onEvent must not invoke handler").isEqualTo(1);
    }

    @Test
    void causalModeCheckpointsEachReleasedEventInOrder() {
        java.util.List<io.onde.sdk.persistence.ChainHead> snapshots = new java.util.ArrayList<>();
        io.onde.sdk.persistence.ConsumerCheckpointer cp =
                new io.onde.sdk.persistence.ConsumerCheckpointer() {
                    @Override
                    public java.util.Optional<io.onde.sdk.persistence.ChainHead> getCheckpoint(
                            String c, String p) {
                        return java.util.Optional.empty();
                    }

                    @Override
                    public void recordCheckpoint(
                            String c,
                            String p,
                            io.onde.sdk.persistence.ChainHead pos) {
                        snapshots.add(pos);
                    }
                };
        List<OndeEvent> received = new ArrayList<>();
        ConsumerDispatcher d =
                ConsumerDispatcher.causal(received::add, CaffeineReorderBuffer.builder().build())
                        .withCheckpointing("c", "p", cp);

        OndeEvent a = event(0xA0, List.of());
        OndeEvent b = event(0xB0, List.of(a.hash().toByteArray()));
        d.onEvent(b); // arrives first; buffered
        d.onEvent(a); // releases a then b
        assertThat(received).containsExactly(a, b);
        assertThat(snapshots).hasSize(2);
        assertThat(snapshots.get(0).hash()).isEqualTo(a.hash());
        assertThat(snapshots.get(1).hash()).isEqualTo(b.hash());
    }

    private static OndeEvent event(int hashByte, List<byte[]> intendedAfter) {
        byte[] hash = new byte[32];
        java.util.Arrays.fill(hash, (byte) hashByte);
        java.util.List<EventHash> ia = new java.util.ArrayList<>();
        for (byte[] p : intendedAfter) {
            ia.add(new EventHash(p));
        }
        return new OndeEvent(
                new EventHash(hash),
                EventHash.GENESIS,
                /* hlc= */ 1L,
                new byte[32],
                new byte[32],
                "payload".getBytes(),
                new byte[64],
                ia);
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        java.util.Arrays.fill(out, b);
        return out;
    }
}
