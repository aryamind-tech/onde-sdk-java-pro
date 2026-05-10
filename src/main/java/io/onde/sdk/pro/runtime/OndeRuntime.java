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

import com.google.protobuf.ByteString;
import io.onde.protocol.chain.HashComputer;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.proto.LifecycleEvent;
import io.onde.protocol.lifecycle.proto.LifecycleEventProto;
import io.onde.protocol.lifecycle.proto.ProducerSuspended;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.sdk.EventSigner;
import io.onde.sdk.persistence.ChainHeadStore;
import io.onde.sdk.persistence.ConsumerCheckpointer;
import io.onde.sdk.pro.runtime.internal.ProducerInvoker;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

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
 *
 * <h2>Lifecycle event emission (D47.1c, D47.2c, D47.4c — F-16 closure, prompt 09.07.1.1)</h2>
 *
 * <p>The runtime exposes {@link #emitLifecycle(byte[], byte[])} for the registrar to fire
 * {@code producer.registered} and {@code consumer.error} lifecycle events through the same
 * configured {@link EventSink} that data events flow through. {@link #markProducerRegistered}
 * records each producer-id seen by the registrar so {@link #shutdown()} can fan out a
 * {@code producer.suspended} event for each on graceful shutdown. The runtime implements
 * {@link AutoCloseable} so Spring-managed beans (or try-with-resources for non-Spring apps)
 * trigger shutdown deterministically.
 */
public final class OndeRuntime implements AutoCloseable {

    private final ChainHeadStore headStore;
    private final ConsumerCheckpointer checkpointer;
    private final EventSigner signer;
    private final byte[] producerKeyFingerprint;
    private final HybridLogicalClock clock;
    private final EventSink sink;
    private final OndeMetrics metrics;
    private final ProducerInvoker producerInvoker;

    /**
     * D47.1c — set of producer-ids that have been emitted as {@code producer.registered}. Used by
     * {@link #shutdown()} to fan out matching {@code producer.suspended} events.
     * {@link LinkedHashSet} preserves registration order so shutdown emission is deterministic.
     */
    private final Set<String> registeredProducerIds =
            Collections.synchronizedSet(new LinkedHashSet<>());

    /** D47.4c — guards {@link #shutdown()} so a second call is a no-op. */
    private final AtomicBoolean shutDown = new AtomicBoolean(false);

    /**
     * D47.4c — schema_hash for the {@link LifecycleEvent} envelope, computed once at
     * construction. The envelope is the canonical wrapper for {@code ProducerSuspended} (and
     * the other non-D47-introduced lifecycle types) per the {@code lifecycle_event.proto} oneof
     * contract. Computed eagerly so the shutdown path doesn't pay a per-call descriptor lookup.
     */
    private final byte[] lifecycleEnvelopeSchemaHash;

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
        this.lifecycleEnvelopeSchemaHash =
                schemaHashOf(LifecycleEvent.getDescriptor().toProto().toByteArray());
    }

    /**
     * Invoke a single {@code @OndeProducer} call. Builds, signs, and persists the event; advances
     * the chain head atomically. See {@link ProducerInvoker#invoke} for the full contract.
     */
    public OndeEvent invokeProducer(
            String producerId, int shardId, byte[] schemaHash, byte[] payload) throws Exception {
        return producerInvoker.invoke(producerId, shardId, schemaHash, payload);
    }

    /**
     * D47.1c / D47.2c — emit a lifecycle event ({@code producer.registered} or
     * {@code consumer.error}) through the configured {@link EventSink}.
     *
     * <p>The runtime builds + signs an {@link OndeEvent} with the given {@code schemaHash} and
     * {@code payload}, then hands it to the sink. The event's {@code parentHash} is
     * {@link EventHash#GENESIS} — v0.1.0 emission is observed at the sink, not chained against
     * the producer's data head; a real lifecycle-chain implementation belongs post-v0.1.0
     * alongside a dedicated lifecycle {@code ChainHeadStore}. The event is signed with the
     * runtime's signer using the producer's key fingerprint so verifiers see the same envelope
     * shape they see for data events.
     *
     * @param schemaHash 32-byte schema-hash from {@code LifecycleSchemaHashes} (e.g.,
     *     {@code PRODUCER_REGISTERED}, {@code CONSUMER_ERROR}, or the envelope schema-hash for
     *     {@code ProducerSuspended})
     * @param payload codec-encoded lifecycle payload bytes
     * @return the signed lifecycle {@link OndeEvent} that the sink received
     * @throws Exception if signing or the sink throws
     */
    public OndeEvent emitLifecycle(byte[] schemaHash, byte[] payload) throws Exception {
        Objects.requireNonNull(schemaHash, "schemaHash");
        Objects.requireNonNull(payload, "payload");
        if (schemaHash.length != EventHash.LENGTH) {
            throw new IllegalArgumentException(
                    "schemaHash must be " + EventHash.LENGTH + " bytes, got " + schemaHash.length);
        }
        long hlc = clock.now();
        byte[] preimage =
                HashComputer.preimage(
                        EventHash.GENESIS,
                        hlc,
                        schemaHash,
                        producerKeyFingerprint,
                        payload,
                        java.util.List.of());
        EventHash newHash =
                HashComputer.computeHash(
                        EventHash.GENESIS,
                        hlc,
                        schemaHash,
                        producerKeyFingerprint,
                        payload,
                        java.util.List.of());
        byte[] signature = signer.sign(preimage);
        OndeEvent event =
                new OndeEvent(
                        newHash,
                        EventHash.GENESIS,
                        hlc,
                        schemaHash,
                        producerKeyFingerprint,
                        payload,
                        signature,
                        java.util.List.of());
        sink.accept(event);
        return event;
    }

    /**
     * D47.1c — record that a producer-id has been emitted as {@code producer.registered}. The
     * registrar calls this from inside its idempotent {@code register(...)} path after the
     * runtime's {@link #emitLifecycle(byte[], byte[])} returns, so {@link #shutdown()} can fan
     * out matching {@code producer.suspended} events. Returns {@code true} the first time a
     * producer-id is recorded and {@code false} on subsequent calls — callers can use the return
     * value to drive idempotent emission decisions.
     */
    public boolean markProducerRegistered(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        return registeredProducerIds.add(producerId);
    }

    /** Snapshot of every producer-id recorded via {@link #markProducerRegistered}. */
    public Set<String> registeredProducerIds() {
        synchronized (registeredProducerIds) {
            return Set.copyOf(registeredProducerIds);
        }
    }

    /**
     * D47.4c — graceful-shutdown lifecycle participation. Iterates the producer-ids previously
     * recorded via {@link #markProducerRegistered(String)} and emits a {@code producer.suspended}
     * event (wrapped in the {@link LifecycleEvent} envelope, schema-hash =
     * {@link LifecycleEvent} descriptor SHA-256) for each. Idempotent — a second call is a
     * no-op. Sink failures are surfaced as the FIRST one observed; subsequent emissions are
     * still attempted so a single broken sink doesn't strand the rest of the shutdown fanout.
     *
     * <p>The Spring Boot starter's {@code OndeAnnotationRegistrar}-companion bean wires this
     * into a {@code @PreDestroy} (or {@code SmartLifecycle.stop()}) method; non-Spring apps
     * either use try-with-resources or call {@link #shutdown()} explicitly from their own
     * shutdown hook.
     */
    public synchronized void shutdown() throws Exception {
        if (!shutDown.compareAndSet(false, true)) {
            return;
        }
        Exception firstFailure = null;
        // Snapshot under the registeredProducerIds monitor; emit outside it so a slow sink
        // doesn't block markProducerRegistered() running on another thread.
        List<String> snapshot;
        synchronized (registeredProducerIds) {
            snapshot = new ArrayList<>(registeredProducerIds);
        }
        for (String producerId : snapshot) {
            try {
                ProducerSuspended body =
                        ProducerSuspended.newBuilder()
                                .setProducerId(producerId)
                                .setReason("SHUTDOWN")
                                .setLastEventHash(ByteString.copyFrom(new byte[EventHash.LENGTH]))
                                .build();
                LifecycleEvent envelope =
                        LifecycleEvent.newBuilder().setSuspended(body).build();
                emitLifecycle(lifecycleEnvelopeSchemaHash, envelope.toByteArray());
            } catch (Exception e) {
                if (firstFailure == null) {
                    firstFailure = e;
                } else {
                    firstFailure.addSuppressed(e);
                }
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    /** {@link AutoCloseable} contract — delegates to {@link #shutdown()}. */
    @Override
    public void close() throws Exception {
        shutdown();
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

    /** Test-visible — schema-hash for the {@link LifecycleEvent} envelope. */
    public byte[] lifecycleEnvelopeSchemaHash() {
        return lifecycleEnvelopeSchemaHash.clone();
    }

    private static byte[] schemaHashOf(byte[] descriptorBytes) {
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            return sha256.digest(descriptorBytes);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Suppressed-unused import marker for {@link LifecycleEventProto} (used via {@link
     * LifecycleEvent}'s outer class chain, kept explicit so static-analysis tools don't strip
     * the import that documents the proto package the envelope lives in).
     */
    @SuppressWarnings("unused")
    private static final Class<?> LIFECYCLE_PROTO_DOC = LifecycleEventProto.class;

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
