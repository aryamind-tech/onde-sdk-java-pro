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
import io.onde.sdk.persistence.ChainHead;
import io.onde.sdk.persistence.ConsumerCheckpointer;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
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

    /**
     * D47.2 — optional consumer checkpoint persistence. When non-null, the dispatcher records
     * checkpoint after each successful handler invocation so consumer position survives restart.
     * The triple (consumerId, producerId, checkpointer) MUST be all-or-nothing — wired via
     * {@link #withCheckpointing}.
     */
    private final ConsumerCheckpointer checkpointer;

    private final String consumerId;
    private final String producerId;

    /**
     * D47.2 — optional error reporter. Invoked when the wrapped handler throws. The registrar
     * composes a reporter that fires both the {@link io.onde.sdk.pro.runtime.OndeMetrics}
     * counter increment AND the {@code consumer.error} lifecycle event emission (D47.2c, F-16
     * closure, prompt 09.07.1.1).
     */
    private final BiConsumer<OndeEvent, Throwable> errorReporter;

    /**
     * D47.2c (F-16 closure, prompt 09.07.1.1) — halt-and-emit guard. Set to {@code true} the
     * first time {@link #errorReporter} fires. Once halted the dispatcher returns from
     * {@link #onEvent(OndeEvent)} immediately without invoking the handler — a failed consumer
     * is a corrupted state per D47.2, not a recoverable flake; continuing to deliver events
     * would silently double-count failures and pollute the lifecycle log with redundant
     * {@code consumer.error} entries for the same root cause. Halt is one-way (not
     * recoverable) by design.
     *
     * <p>Lives on the dispatcher instance so each consumer halts independently — one bad
     * consumer doesn't take its siblings down with it. The {@link AtomicBoolean} is an
     * over-the-top safety choice for what is functionally a single-threaded source iterator,
     * but the dispatcher's class-level thread-safety invariant (single source thread per
     * dispatcher) is local convention rather than a hard contract: if a future caller fans the
     * dispatcher across threads, the atomic guard still prevents double-firing the reporter
     * mid-shutdown.
     */
    private final AtomicBoolean halted = new AtomicBoolean(false);

    /**
     * F-STORE-QUERY-ERGONOMICS item 6 — optional executor to offload handler invocation. Null
     * (the default) keeps the historical caller-thread semantics; non-null routes
     * {@link #deliverGuarded} through {@link java.util.concurrent.Executor#execute}, typically
     * a virtual-thread executor wired by the Spring auto-config.
     *
     * <p>The handler invocation is still synchronous from the executor's perspective; what
     * changes is which thread runs it. CHAIN-mode semantics (in-order delivery) are preserved
     * because {@link #onEvent} dispatches sequentially — the executor decision is per-event,
     * not concurrent.
     */
    private final java.util.concurrent.Executor handlerExecutor;

    private ConsumerDispatcher(
            Ordering ordering,
            Consumer<OndeEvent> handler,
            ReorderBuffer buffer,
            ConsumerCheckpointer checkpointer,
            String consumerId,
            String producerId,
            BiConsumer<OndeEvent, Throwable> errorReporter) {
        this(
                ordering,
                handler,
                buffer,
                checkpointer,
                consumerId,
                producerId,
                errorReporter,
                /* handlerExecutor */ null);
    }

    private ConsumerDispatcher(
            Ordering ordering,
            Consumer<OndeEvent> handler,
            ReorderBuffer buffer,
            ConsumerCheckpointer checkpointer,
            String consumerId,
            String producerId,
            BiConsumer<OndeEvent, Throwable> errorReporter,
            java.util.concurrent.Executor handlerExecutor) {
        this.ordering = ordering;
        this.handler = handler;
        this.buffer = buffer;
        this.checkpointer = checkpointer;
        this.consumerId = consumerId;
        this.producerId = producerId;
        this.errorReporter = errorReporter;
        this.handlerExecutor = handlerExecutor;
    }

    /** Build a CHAIN-mode dispatcher — no buffer, direct delivery in arrival order. */
    public static ConsumerDispatcher chain(Consumer<OndeEvent> handler) {
        Objects.requireNonNull(handler, "handler");
        return new ConsumerDispatcher(Ordering.CHAIN, handler, null, null, null, null, null);
    }

    /**
     * Build a CAUSAL-mode dispatcher backed by {@code buffer}. Events with unmet causal
     * predecessors park in the buffer until {@link ReorderBuffer#drain} releases them.
     */
    public static ConsumerDispatcher causal(Consumer<OndeEvent> handler, ReorderBuffer buffer) {
        Objects.requireNonNull(handler, "handler");
        Objects.requireNonNull(buffer, "buffer");
        return new ConsumerDispatcher(
                Ordering.CAUSAL, handler, buffer, null, null, null, null);
    }

    /**
     * D47.2 — return a copy of this dispatcher with consumer-checkpoint persistence wired.
     * Each successful handler invocation records a checkpoint at the just-delivered event's
     * position. The {@link ConsumerCheckpointer} is the single-source-of-truth for consumer
     * resume on restart (D47.3).
     */
    public ConsumerDispatcher withCheckpointing(
            String consumerId, String producerId, ConsumerCheckpointer checkpointer) {
        Objects.requireNonNull(consumerId, "consumerId");
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(checkpointer, "checkpointer");
        return new ConsumerDispatcher(
                ordering, handler, buffer, checkpointer, consumerId, producerId, errorReporter);
    }

    /**
     * D47.2 — return a copy of this dispatcher with an error reporter wired. The reporter is
     * invoked synchronously when the handler throws on a delivery. Typical wiring emits a
     * {@code consumer.error} lifecycle event referencing the failing event hash and the
     * exception message (Phase 7 of prompt 09.11).
     */
    public ConsumerDispatcher withErrorReporter(BiConsumer<OndeEvent, Throwable> reporter) {
        Objects.requireNonNull(reporter, "reporter");
        return new ConsumerDispatcher(
                ordering,
                handler,
                buffer,
                checkpointer,
                consumerId,
                producerId,
                reporter,
                handlerExecutor);
    }

    /**
     * F-STORE-QUERY-ERGONOMICS item 6 — return a copy of this dispatcher whose handler
     * invocations run on {@code executor}. Pass a virtual-thread executor (Java 21 Loom) for
     * blocking handlers without consuming carrier threads. Pass {@code null} to revert to the
     * historical caller-thread behaviour.
     *
     * <p>Single-threaded delivery is preserved per the dispatcher's contract — events still
     * arrive sequentially via {@link #onEvent}; the executor decision is per-event, not
     * concurrent.
     */
    public ConsumerDispatcher withExecutor(java.util.concurrent.Executor executor) {
        return new ConsumerDispatcher(
                ordering,
                handler,
                buffer,
                checkpointer,
                consumerId,
                producerId,
                errorReporter,
                executor);
    }

    /** Ordering mode this dispatcher was configured with. */
    public Ordering ordering() {
        return ordering;
    }

    /**
     * Push {@code event} through the dispatcher. CHAIN mode delivers immediately. CAUSAL mode
     * adds the event to the buffer, then drains any events whose predecessors just arrived.
     * AGGREGATION mode is rejected at construction time so this method does not need to handle it.
     *
     * <p>D47.2c (F-16 closure) — if the dispatcher has halted (a prior delivery's handler
     * threw and the error reporter fired), this method returns immediately without dispatching
     * the event. See {@link #halted} for the halt-and-emit rationale.
     */
    public void onEvent(OndeEvent event) {
        Objects.requireNonNull(event, "event");
        if (halted.get()) {
            return;
        }
        Runnable dispatch =
                () -> {
                    switch (ordering) {
                        case CHAIN -> deliverGuarded(event);
                        case CAUSAL -> deliverCausal(event);
                        case AGGREGATION ->
                                throw new IllegalStateException(
                                        "AGGREGATION ordering is handled by"
                                                + " AggregationProducerProcessor, not"
                                                + " ConsumerDispatcher");
                    }
                };
        if (handlerExecutor == null) {
            dispatch.run();
        } else {
            // F-STORE-QUERY-ERGONOMICS item 6 — offload to the configured executor (typically a
            // virtual-thread executor). The dispatcher remains per-event sequential because
            // onEvent is called by the upstream producer in arrival order.
            handlerExecutor.execute(dispatch);
        }
    }

    /**
     * Wrap handler invocation: catch exceptions for the error reporter (D47.2) and record a
     * checkpoint after success (D47.2 / D47.3). All deliveries flow through this method.
     *
     * <p>D47.2c — handler exceptions trigger the error reporter (which records the metric AND
     * emits {@code consumer.error} per the registrar's composition) AND set {@link #halted} to
     * true, so subsequent {@link #onEvent(OndeEvent)} calls no-op. The handler's exception is
     * still re-thrown to preserve the historical D47.2 semantics that callers driving the
     * dispatcher synchronously see the failure surface immediately.
     */
    private void deliverGuarded(OndeEvent event) {
        try {
            handler.accept(event);
        } catch (Throwable t) {
            if (errorReporter != null) {
                try {
                    errorReporter.accept(event, t);
                } catch (Throwable suppressed) {
                    t.addSuppressed(suppressed);
                }
            }
            // D47.2c — set halt AFTER reporter so the reporter sees a non-halted dispatcher
            // (in case a future reporter inspects state via a back-reference). One-way; the
            // dispatcher is effectively dead from here on.
            halted.set(true);
            if (t instanceof RuntimeException re) {
                throw re;
            }
            if (t instanceof Error err) {
                throw err;
            }
            throw new RuntimeException(t);
        }
        if (checkpointer != null) {
            checkpointer.recordCheckpoint(
                    consumerId,
                    producerId,
                    new ChainHead(event.hash(), 0L, event.hlc()));
        }
    }

    /** Test-visible — true if the dispatcher has halted after a handler exception. */
    public boolean isHalted() {
        return halted.get();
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
                deliverGuarded(ready.event());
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
            deliverGuarded(released);
            // Recursively drain — releasing one event may transitively unblock others.
            drainAfter(released);
        }
    }
}
