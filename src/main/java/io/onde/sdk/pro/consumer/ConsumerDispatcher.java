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

import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.annotations.Ordering;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Routes events from a source log to a {@code @OndeConsumer}-annotated handler according to the
 * declared {@link Ordering} mode (D44.7, prompt 09.08).
 *
 * <ul>
 *   <li>{@link Ordering#CHAIN} (default) — bypasses the {@link ReorderBuffer}; delivers in
 *       arrival order. The framework's source iterator is already chain-ordered, so direct
 *       delivery preserves the per-producer HARD ordering guarantee.
 *   <li>{@link Ordering#CAUSAL} — routes through a {@link ReorderBuffer}. Events are parked
 *       until their {@code intended_after} predecessors arrive, then released in causal order.
 *       TTL expiry triggers the buffer's configured {@link BufferEvictionPolicy} —
 *       {@link AnomalyEmittingEvictionPolicy} by default.
 *   <li>{@link Ordering#AGGREGATION} — multi-input join semantics. Out of scope for this
 *       dispatcher; aggregation lives in {@link io.onde.sdk.pro.aggregation
 *       AggregationProducerProcessor}. Constructing a dispatcher in AGGREGATION mode without
 *       a buffer is an error.
 * </ul>
 *
 * <h2>Thread-safety</h2>
 *
 * <p>The dispatcher is safe to call from a single source thread. Multi-threaded source iteration
 * is the buffer's responsibility (CaffeineReorderBuffer is per-key thread-safe; CHAIN mode has
 * no shared state).
 */
public final class ConsumerDispatcher {

    private final Ordering ordering;
    private final Consumer<OndeEvent> handler;
    private final ReorderBuffer buffer;

    private ConsumerDispatcher(
            Ordering ordering, Consumer<OndeEvent> handler, ReorderBuffer buffer) {
        this.ordering = ordering;
        this.handler = handler;
        this.buffer = buffer;
    }

    /** Build a CHAIN-mode dispatcher — no buffer, direct delivery in arrival order. */
    public static ConsumerDispatcher chain(Consumer<OndeEvent> handler) {
        Objects.requireNonNull(handler, "handler");
        return new ConsumerDispatcher(Ordering.CHAIN, handler, null);
    }

    /**
     * Build a CAUSAL-mode dispatcher backed by {@code buffer}. Events with unmet causal
     * predecessors park in the buffer until {@link ReorderBuffer#drain} releases them.
     */
    public static ConsumerDispatcher causal(Consumer<OndeEvent> handler, ReorderBuffer buffer) {
        Objects.requireNonNull(handler, "handler");
        Objects.requireNonNull(buffer, "buffer");
        return new ConsumerDispatcher(Ordering.CAUSAL, handler, buffer);
    }

    /** Ordering mode this dispatcher was configured with. */
    public Ordering ordering() {
        return ordering;
    }

    /**
     * Push {@code event} through the dispatcher. CHAIN mode delivers immediately. CAUSAL mode
     * adds the event to the buffer, then drains any events whose predecessors just arrived.
     * AGGREGATION mode is rejected at construction time so this method does not need to handle it.
     */
    public void onEvent(OndeEvent event) {
        Objects.requireNonNull(event, "event");
        switch (ordering) {
            case CHAIN -> handler.accept(event);
            case CAUSAL -> deliverCausal(event);
            case AGGREGATION ->
                    throw new IllegalStateException(
                            "AGGREGATION ordering is handled by AggregationProducerProcessor,"
                                    + " not ConsumerDispatcher");
        }
    }

    private void deliverCausal(OndeEvent event) {
        // First, deliver the event itself if its predecessors have already arrived. Then drain
        // any events that were parked waiting on this event's hash.
        //
        // Implementation detail: ReorderBuffer.add() on an event whose deps are met buffers it
        // briefly, but immediately-following drain(event.hash()) releases it. To avoid the
        // round-trip, we use the rich consume() API on CaffeineReorderBuffer when available;
        // generic ReorderBuffer falls back to add() + drain(self).
        if (buffer instanceof CaffeineReorderBuffer caffeine) {
            CaffeineReorderBuffer.DeliveryDecision decision = caffeine.consume(event);
            if (decision instanceof CaffeineReorderBuffer.DeliveryDecision.DeliverNow ready) {
                handler.accept(ready.event());
                drainAfter(event);
            }
            // Buffered / AlreadyDelivered / DroppedDecommissioned: nothing to deliver yet (or ever).
            return;
        }
        // Generic fallback for non-Caffeine ReorderBuffer implementations.
        buffer.add(event);
        drainAfter(event);
    }

    private void drainAfter(OndeEvent justDelivered) {
        for (OndeEvent released : buffer.drain(justDelivered.hash().toByteArray())) {
            handler.accept(released);
            // Recursively drain — releasing one event may transitively unblock others.
            drainAfter(released);
        }
    }
}
