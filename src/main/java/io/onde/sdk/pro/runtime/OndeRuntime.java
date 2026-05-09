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

import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.sdk.EventSigner;
import io.onde.sdk.persistence.ChainHeadStore;
import io.onde.sdk.persistence.ConsumerCheckpointer;
import io.onde.sdk.pro.runtime.internal.ProducerInvoker;
import java.util.Objects;

/**
 * Central facade for the annotation runtime (D47, prompt 09.11). Wires together a
 * {@link ChainHeadStore}, an {@link EventSink}, an {@link EventSigner}, and an {@link OndeMetrics}
 * holder; exposes a thin {@link #invokeProducer} entry point for both reflective and compile-
 * time annotation scanners.
 *
 * <h2>What this class does NOT do</h2>
 *
 * <p>{@code OndeRuntime} is the wiring layer. It does not own:
 *
 * <ul>
 *   <li>Aggregation semantics — that's {@code AggregationProducerProcessor} (09.08 / D44.6).
 *   <li>Consumer fan-out + reorder buffers — that's {@code ConsumerDispatcher} (09.08, extended
 *       per D47.2). The runtime holds a reference for callers wiring consumer methods, but
 *       dispatcher logic stays in its own class.
 *   <li>Annotation discovery — that's {@code ReflectiveAnnotationScanner} or the compile-time
 *       processor (D47.5).
 * </ul>
 *
 * <p>Build via {@link #builder} and reuse the same instance across all annotated methods in the
 * application.
 */
public final class OndeRuntime {

    private final ChainHeadStore headStore;
    private final ConsumerCheckpointer checkpointer;
    private final EventSigner signer;
    private final byte[] producerKeyFingerprint;
    private final HybridLogicalClock clock;
    private final EventSink sink;
    private final OndeMetrics metrics;
    private final ProducerInvoker producerInvoker;

    private OndeRuntime(Builder b) {
        this.headStore = Objects.requireNonNull(b.headStore, "headStore");
        this.checkpointer = Objects.requireNonNull(b.checkpointer, "checkpointer");
        this.signer = Objects.requireNonNull(b.signer, "signer");
        this.producerKeyFingerprint = Objects.requireNonNull(b.producerKeyFingerprint, "producerKeyFingerprint").clone();
        if (this.producerKeyFingerprint.length != 32) {
            throw new IllegalArgumentException(
                    "producerKeyFingerprint must be 32 bytes, got "
                            + this.producerKeyFingerprint.length);
        }
        this.clock = b.clock != null ? b.clock : new HybridLogicalClock();
        this.sink = Objects.requireNonNull(b.sink, "sink");
        this.metrics = b.metrics != null ? b.metrics : new OndeMetrics();
        this.producerInvoker =
                new ProducerInvoker(
                        headStore,
                        signer,
                        this.producerKeyFingerprint,
                        clock,
                        sink,
                        metrics);
    }

    /**
     * Invoke a single {@code @OndeProducer} call. Builds, signs, and persists the event; advances
     * the chain head atomically. See {@link ProducerInvoker#invoke} for the full contract.
     */
    public OndeEvent invokeProducer(
            String producerId, int shardId, byte[] schemaHash, byte[] payload) throws Exception {
        return producerInvoker.invoke(producerId, shardId, schemaHash, payload);
    }

    public ChainHeadStore chainHeadStore() {
        return headStore;
    }

    public ConsumerCheckpointer consumerCheckpointer() {
        return checkpointer;
    }

    public OndeMetrics metrics() {
        return metrics;
    }

    public EventSigner signer() {
        return signer;
    }

    public byte[] producerKeyFingerprint() {
        return producerKeyFingerprint.clone();
    }

    public HybridLogicalClock clock() {
        return clock;
    }

    public EventSink sink() {
        return sink;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Builder for {@link OndeRuntime}. All fields except clock and metrics are required. */
    public static final class Builder {
        private ChainHeadStore headStore;
        private ConsumerCheckpointer checkpointer;
        private EventSigner signer;
        private byte[] producerKeyFingerprint;
        private HybridLogicalClock clock;
        private EventSink sink;
        private OndeMetrics metrics;

        public Builder chainHeadStore(ChainHeadStore s) {
            this.headStore = s;
            return this;
        }

        public Builder consumerCheckpointer(ConsumerCheckpointer s) {
            this.checkpointer = s;
            return this;
        }

        public Builder signer(EventSigner s) {
            this.signer = s;
            return this;
        }

        public Builder producerKeyFingerprint(byte[] fp) {
            this.producerKeyFingerprint = fp;
            return this;
        }

        public Builder clock(HybridLogicalClock c) {
            this.clock = c;
            return this;
        }

        public Builder sink(EventSink s) {
            this.sink = s;
            return this;
        }

        public Builder metrics(OndeMetrics m) {
            this.metrics = m;
            return this;
        }

        public OndeRuntime build() {
            return new OndeRuntime(this);
        }
    }
}
