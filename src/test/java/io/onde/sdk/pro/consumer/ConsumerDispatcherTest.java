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
            java.lang.reflect.Constructor<ConsumerDispatcher> ctor =
                    ConsumerDispatcher.class.getDeclaredConstructor(
                            Ordering.class, java.util.function.Consumer.class, ReorderBuffer.class);
            ctor.setAccessible(true);
            return ctor.newInstance(Ordering.AGGREGATION, handler, buffer);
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
