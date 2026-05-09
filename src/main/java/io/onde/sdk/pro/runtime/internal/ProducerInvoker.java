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
package io.onde.sdk.pro.runtime.internal;

import io.onde.protocol.chain.HashComputer;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.sdk.EventSigner;
import io.onde.sdk.persistence.ChainHead;
import io.onde.sdk.persistence.ChainHeadStore;
import io.onde.sdk.pro.runtime.EventSink;
import io.onde.sdk.pro.runtime.OndeMetrics;
import java.util.List;
import java.util.Objects;

/**
 * Runtime invoker for {@code @OndeProducer}-annotated methods (D47.1, prompt 09.11). Builds a
 * canonically-encoded {@link OndeEvent} from the developer's payload bytes, advances the
 * producer's chain head atomically via {@link ChainHeadStore}, and hands the event to the
 * configured {@link EventSink}.
 *
 * <h2>Distinct from {@code AggregationProducerProcessor}</h2>
 *
 * <p>This class is single-event-per-call: no joins, no idempotency token derivation. The
 * {@code @OndeAggregationProducer} runtime ({@code AggregationProducerProcessor}, 09.08 / D44.6)
 * handles those — it owns its own chain construction sequence and is NOT replaced by this class.
 *
 * <h2>Retry on CAS failure</h2>
 *
 * <p>Concurrent producers on the same chain may race on the head CAS. This invoker retries up to
 * {@link #DEFAULT_MAX_CAS_RETRIES} times, re-reading the head between attempts. Persistent
 * contention surfaces as an {@link IllegalStateException} so callers can apply application-level
 * back-off rather than burn CPU here.
 */
public final class ProducerInvoker {

    public static final int DEFAULT_MAX_CAS_RETRIES = 256;

    private final ChainHeadStore headStore;
    private final EventSigner signer;
    private final byte[] producerKeyFingerprint;
    private final HybridLogicalClock clock;
    private final EventSink sink;
    private final OndeMetrics metrics;
    private final int maxCasRetries;

    public ProducerInvoker(
            ChainHeadStore headStore,
            EventSigner signer,
            byte[] producerKeyFingerprint,
            HybridLogicalClock clock,
            EventSink sink,
            OndeMetrics metrics) {
        this(
                headStore,
                signer,
                producerKeyFingerprint,
                clock,
                sink,
                metrics,
                DEFAULT_MAX_CAS_RETRIES);
    }

    ProducerInvoker(
            ChainHeadStore headStore,
            EventSigner signer,
            byte[] producerKeyFingerprint,
            HybridLogicalClock clock,
            EventSink sink,
            OndeMetrics metrics,
            int maxCasRetries) {
        this.headStore = Objects.requireNonNull(headStore, "headStore");
        this.signer = Objects.requireNonNull(signer, "signer");
        this.producerKeyFingerprint = producerKeyFingerprint.clone();
        this.clock = Objects.requireNonNull(clock, "clock");
        this.sink = Objects.requireNonNull(sink, "sink");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        if (maxCasRetries <= 0) {
            throw new IllegalArgumentException(
                    "maxCasRetries must be positive: " + maxCasRetries);
        }
        this.maxCasRetries = maxCasRetries;
    }

    /**
     * Invoke a single {@code @OndeProducer} call. Builds and signs the event, atomically advances
     * the chain head, then hands the event to the sink. Returns the signed event so callers can
     * inspect its hash.
     *
     * @param producerId producer chain id
     * @param shardId shard within the producer
     * @param schemaHash 32-byte schema fingerprint of the payload
     * @param payload the developer's serialised payload bytes
     * @return the signed {@link OndeEvent} that landed on the chain
     * @throws Exception if the sink throws (after CAS — head has already advanced)
     */
    public OndeEvent invoke(
            String producerId, int shardId, byte[] schemaHash, byte[] payload) throws Exception {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(schemaHash, "schemaHash");
        Objects.requireNonNull(payload, "payload");
        long startNanos = System.nanoTime();
        try {
            for (int attempt = 0; attempt < maxCasRetries; attempt++) {
                ChainHead prev = headStore.getHead(producerId, shardId).orElse(ChainHead.GENESIS);
                long hlc = clock.now();
                byte[] preimage =
                        HashComputer.preimage(
                                prev.hash(),
                                hlc,
                                schemaHash,
                                producerKeyFingerprint,
                                payload,
                                List.of());
                EventHash newHash =
                        HashComputer.computeHash(
                                prev.hash(),
                                hlc,
                                schemaHash,
                                producerKeyFingerprint,
                                payload,
                                List.of());
                byte[] signature = signer.sign(preimage);
                OndeEvent event =
                        new OndeEvent(
                                newHash,
                                prev.hash(),
                                hlc,
                                schemaHash,
                                producerKeyFingerprint,
                                payload,
                                signature,
                                List.of());
                ChainHead next =
                        new ChainHead(newHash, prev.producerSeq() + 1, hlc);
                if (headStore.compareAndSwap(producerId, shardId, prev, next)) {
                    sink.accept(event);
                    metrics.recordProducerInvocation(
                            producerId, System.nanoTime() - startNanos, true);
                    return event;
                }
                metrics.recordProducerCasRetry(producerId);
                // Yield to let the winning thread progress; cheap CPU hint, no actual sleep.
                Thread.yield();
            }
            metrics.recordProducerInvocation(
                    producerId, System.nanoTime() - startNanos, false);
            throw new IllegalStateException(
                    "ProducerInvoker.invoke gave up after "
                            + maxCasRetries
                            + " CAS attempts on producer "
                            + producerId
                            + "/"
                            + shardId
                            + " — persistent contention; back off and retry at the application"
                            + " layer.");
        } catch (Exception e) {
            metrics.recordProducerInvocation(
                    producerId, System.nanoTime() - startNanos, false);
            throw e;
        }
    }
}
