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

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.pro.producer.EventProducer;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Runtime for the {@code @OndeAggregationProducer} contract (T11/T12). Receives input events from
 * each declared input log, persists per-window join state in {@link PartialAggregationStore}, and —
 * once every input for a window has arrived — invokes the user {@link AggregationHandler} and
 * writes its output via an {@link EventProducer}.
 *
 * <h2>Exactly-once</h2>
 *
 * <p>The output write's idempotency token is derived deterministically from the input event hashes:
 * {@code SHA-256} over those hashes sorted lexicographically. Same inputs → same token, regardless
 * of arrival order. The producer's dedup index then absorbs any duplicate write that a
 * crash-recovery loop would otherwise emit. The developer never constructs the token; the
 * intendedAfter list is similarly derived from the join inputs.
 *
 * <h2>Crash recovery</h2>
 *
 * <p>{@link #recover()} walks every persisted partial state. Windows that have collected all inputs
 * are fed back through the same write path as a fresh complete window — if the output was already
 * written, the producer's dedup absorbs it and the partial state is cleared; if the crash happened
 * before the output write, the output lands now. Either way, exactly one output event exists per
 * complete input set.
 *
 * <h2>Concurrency</h2>
 *
 * <p>Aggregation is serialised per correlation key via a stripe of intrinsic locks. The stripe is
 * sized to {@code Runtime.availableProcessors() * 4} by default; a single-threaded test driver
 * never contends. Writes from concurrent input streams to <em>different</em> windows proceed in
 * parallel; writes targeting the same window serialise.
 */
public final class AggregationProducerProcessor implements AutoCloseable {

    private static final Logger LOG =
            Logger.getLogger(AggregationProducerProcessor.class.getName());

    private final List<String> inputs;
    private final String outputName;
    private final EventProducer producer;
    private final PartialAggregationStore partialStore;
    private final boolean ownsPartialStore;
    private final AggregationHandler handler;
    private final CorrelationKeyExtractor keyExtractor;
    private final PartialAggregationEmitter partialEmitter;
    private final Object[] stripes;

    private AggregationProducerProcessor(Builder b) {
        this.inputs = List.copyOf(b.inputs);
        this.outputName = b.outputName;
        this.producer = b.producer;
        this.partialStore = b.partialStore;
        this.ownsPartialStore = b.ownsPartialStore;
        this.handler = b.handler;
        this.keyExtractor = b.keyExtractor;
        // D44.8 (F-18 closure) — default to noop() so existing call sites that don't wire a
        // lifecycle emitter keep the pre-09.07.1.3 behaviour. Production wiring passes
        // DefaultPartialAggregationEmitter over OndeRuntime::emitLifecycle.
        this.partialEmitter =
                b.partialEmitter != null ? b.partialEmitter : PartialAggregationEmitter.noop();
        int stripeCount = Math.max(1, Runtime.getRuntime().availableProcessors() * 4);
        this.stripes = new Object[stripeCount];
        for (int i = 0; i < stripeCount; i++) {
            this.stripes[i] = new Object();
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /** The output log name this aggregation writes to (for diagnostics). */
    public String outputName() {
        return outputName;
    }

    /** The declared input log names, in order. */
    public List<String> inputs() {
        return inputs;
    }

    /**
     * Feed an event from one of the declared input logs into the join. If the event completes a
     * window, the handler is invoked and the output is written; otherwise the event is appended to
     * the window's partial state and {@link Optional#empty()} is returned. If the event arrives for
     * an already-completed window (i.e. duplicate from a re-delivery), the output's existing hash
     * is returned via the producer's dedup path.
     *
     * @param inputLogName the input log this event arrived from — must be one of the declared
     *     {@link #inputs()}.
     * @param event the event itself.
     * @return the output event, if this call completed a window; empty if the window is still
     *     gathering inputs.
     */
    public Optional<OndeEvent> onInputEvent(String inputLogName, OndeEvent event)
            throws IOException {
        Objects.requireNonNull(inputLogName, "inputLogName");
        Objects.requireNonNull(event, "event");
        if (!inputs.contains(inputLogName)) {
            throw new IllegalArgumentException(
                    "input log " + inputLogName + " is not declared on this aggregation");
        }

        String key = keyExtractor.extract(event);
        Objects.requireNonNull(
                key, "correlation key extractor returned null for event " + event.hash());

        synchronized (lockFor(key)) {
            PartialState existing =
                    partialStore.get(key).orElseGet(() -> new PartialState(key, Map.of()));
            Map<String, OndeEvent> merged = new LinkedHashMap<>(existing.received());
            merged.put(inputLogName, event);
            PartialState updated = new PartialState(key, merged);

            if (!updated.isComplete(inputs.size())) {
                partialStore.put(updated);
                // D44.8 (F-18 closure) — emit AFTER the checkpoint persists. The just-arrived
                // event's hash is the deterministic receivedHash for both the live path and any
                // future replay (it's already part of the persisted state).
                partialEmitter.emitPartial(updated, event.hash());
                return Optional.empty();
            }

            // All inputs collected — durably checkpoint the complete state before invoking the
            // handler so that a crash mid-handler restarts with the full window intact.
            partialStore.put(updated);
            // D44.8 — emit the final partial that completes the window before the aggregated
            // output. This matches the "feed N inputs → N emissions" contract in
            // AggregationPartialEmissionTest.
            partialEmitter.emitPartial(updated, event.hash());
            return Optional.of(emitOutput(updated));
        }
    }

    /**
     * Replay every persisted partial state. Complete windows have their handler re-invoked and the
     * output re-written through the dedup-aware producer; the partial state is cleared on success.
     * Incomplete windows are left in place — subsequent input events will fill them.
     *
     * <p>Failures are isolated per partial: an exception emitting one window does NOT prevent the
     * remaining windows from being processed. The returned {@link RecoveryReport} carries counters
     * and a per-failure list so the caller can decide whether to alert / retry / abort.
     *
     * <p>Call once at startup, before {@link #onInputEvent(String, OndeEvent)}.
     */
    public RecoveryReport recover() {
        int total = 0;
        int complete = 0;
        int succeeded = 0;
        List<RecoveryFailure> failures = new ArrayList<>();

        for (PartialState state : partialStore.all()) {
            total++;
            if (!state.isComplete(inputs.size())) {
                LOG.log(
                        Level.FINE,
                        () ->
                                "recover: partial state for "
                                        + state.correlationKey()
                                        + " has "
                                        + state.received().size()
                                        + " of "
                                        + inputs.size()
                                        + " inputs — leaving for runtime to complete");
                continue;
            }
            complete++;
            try {
                // Re-emit through the same path as a freshly-completed window. The producer's
                // dedup absorbs any duplicate output that was already written before the crash.
                synchronized (lockFor(state.correlationKey())) {
                    // D44.9 (F-18 closure) — re-emit the aggregation.partial event with the
                    // deterministic last folded input hash so the proto payload is byte-identical
                    // to the original emission. foldedInputHashes() returns lex-sorted hashes
                    // derived in-memory from the persisted PartialState (no on-disk format change).
                    List<EventHash> folded = state.foldedInputHashes();
                    if (!folded.isEmpty()) {
                        partialEmitter.emitPartial(state, folded.get(folded.size() - 1));
                    }
                    emitOutput(state);
                }
                succeeded++;
            } catch (Exception e) {
                LOG.log(
                        Level.WARNING,
                        e,
                        () ->
                                "recover: failed to emit complete window "
                                        + state.correlationKey()
                                        + " — partial state retained for next recover() attempt");
                failures.add(
                        new RecoveryFailure(
                                state.correlationKey(),
                                e.getClass().getSimpleName() + ": " + e.getMessage(),
                                e));
                // Continue processing remaining partials.
            }
        }

        return new RecoveryReport(total, complete, succeeded, List.copyOf(failures));
    }

    /**
     * Outcome of a {@link #recover()} call. Carries enough counters to drive a "did we fully
     * recover?" decision plus a per-failure list for diagnostics / alerting.
     */
    public record RecoveryReport(
            int totalPartialsScanned,
            int completePartialsFound,
            int successfullyEmitted,
            List<RecoveryFailure> failures) {
        public RecoveryReport {
            failures = List.copyOf(failures);
        }
    }

    /** One per-window failure surfaced through {@link RecoveryReport#failures()}. */
    public record RecoveryFailure(String correlationKey, String reason, Throwable cause) {
        public RecoveryFailure {
            Objects.requireNonNull(correlationKey, "correlationKey");
            Objects.requireNonNull(reason, "reason");
            Objects.requireNonNull(cause, "cause");
        }
    }

    @Override
    public void close() {
        if (ownsPartialStore) {
            partialStore.close();
        }
    }

    private OndeEvent emitOutput(PartialState complete) throws IOException {
        // Order events by declared input order so the handler sees a stable mapping by name.
        Map<String, OndeEvent> orderedInputs = new LinkedHashMap<>();
        for (String name : inputs) {
            OndeEvent e = complete.received().get(name);
            if (e == null) {
                throw new IllegalStateException(
                        "internal: partial state marked complete but missing input " + name);
            }
            orderedInputs.put(name, e);
        }
        byte[] payload = handler.aggregate(orderedInputs);
        Objects.requireNonNull(payload, "aggregation handler returned null payload");

        List<EventHash> intendedAfter =
                orderedInputs.values().stream().map(OndeEvent::hash).toList();
        byte[] idempotencyToken = computeIdempotencyToken(intendedAfter);

        OndeEvent output =
                producer.write()
                        .payload(payload)
                        .idempotencyToken(idempotencyToken)
                        .intendedAfter(intendedAfter)
                        .send();

        // Once the output is durably written (or proven duplicate), the partial state is no
        // longer needed. Clear AFTER the write so a crash before this point still finds the
        // complete state on next recover().
        partialStore.remove(complete.correlationKey());
        return output;
    }

    private Object lockFor(String key) {
        return stripes[Math.floorMod(key.hashCode(), stripes.length)];
    }

    /**
     * Derive the output's idempotency token from the input hashes. Per D44.3 (prompt 09.08),
     * delegates to {@link IdempotencyTokenDeriver#derive} as the single source of truth — the
     * deriver and this processor must produce byte-identical tokens so chain replay reproduces
     * the same dedup keys.
     */
    static byte[] computeIdempotencyToken(List<EventHash> inputHashes) {
        List<byte[]> bytes = new ArrayList<>(inputHashes.size());
        for (EventHash h : inputHashes) {
            bytes.add(h.toByteArray());
        }
        return IdempotencyTokenDeriver.derive(bytes);
    }

    /** Fluent configuration for {@link AggregationProducerProcessor}. */
    public static final class Builder {

        private List<String> inputs;
        private String outputName;
        private EventProducer producer;
        private PartialAggregationStore partialStore;
        private boolean ownsPartialStore;
        private AggregationHandler handler;
        private CorrelationKeyExtractor keyExtractor;
        private PartialAggregationEmitter partialEmitter;

        private Builder() {}

        /** Declared input log names — order is preserved through to the handler. */
        public Builder inputs(List<String> inputs) {
            this.inputs = List.copyOf(inputs);
            return this;
        }

        /** Output log name — diagnostic only; the producer determines the actual write target. */
        public Builder output(String name) {
            this.outputName = Objects.requireNonNull(name, "name");
            return this;
        }

        /** The producer that writes the output event. */
        public Builder producer(EventProducer producer) {
            this.producer = Objects.requireNonNull(producer, "producer");
            return this;
        }

        /**
         * The partial-state store. The processor takes ownership when constructed via this method —
         * {@link AggregationProducerProcessor#close()} closes the store. Use {@link
         * #partialStore(PartialAggregationStore, boolean)} to share the store across multiple
         * processors.
         */
        public Builder partialStore(PartialAggregationStore store) {
            return partialStore(store, true);
        }

        /**
         * @param store partial-state store
         * @param ownsStore if true, the processor closes {@code store} on its own close. If false,
         *     the caller retains ownership.
         */
        public Builder partialStore(PartialAggregationStore store, boolean ownsStore) {
            this.partialStore = Objects.requireNonNull(store, "store");
            this.ownsPartialStore = ownsStore;
            return this;
        }

        /** The user computation invoked once per complete window. */
        public Builder handler(AggregationHandler handler) {
            this.handler = Objects.requireNonNull(handler, "handler");
            return this;
        }

        /** Extracts the join correlation key from each input event. */
        public Builder correlationKeyExtractor(CorrelationKeyExtractor extractor) {
            this.keyExtractor = Objects.requireNonNull(extractor, "extractor");
            return this;
        }

        /**
         * Lifecycle emitter for {@code aggregation.partial} events (D44.5 / D44.8 / D44.9, F-18
         * closure). Optional — defaults to {@link PartialAggregationEmitter#noop()} for backward
         * compat with pre-09.07.1.3 call sites that don't wire a lifecycle chain. Production
         * deployments pass {@link DefaultPartialAggregationEmitter} backed by {@code
         * OndeRuntime::emitLifecycle}.
         */
        public Builder partialEmitter(PartialAggregationEmitter emitter) {
            this.partialEmitter = Objects.requireNonNull(emitter, "emitter");
            return this;
        }

        public AggregationProducerProcessor build() {
            Objects.requireNonNull(inputs, "inputs");
            if (inputs.isEmpty()) {
                throw new IllegalArgumentException("inputs must not be empty");
            }
            Objects.requireNonNull(outputName, "output");
            Objects.requireNonNull(producer, "producer");
            Objects.requireNonNull(partialStore, "partialStore");
            Objects.requireNonNull(handler, "handler");
            Objects.requireNonNull(keyExtractor, "correlationKeyExtractor");
            return new AggregationProducerProcessor(this);
        }
    }
}
