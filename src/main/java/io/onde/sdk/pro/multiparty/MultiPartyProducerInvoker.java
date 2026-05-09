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
package io.onde.sdk.pro.multiparty;

import io.onde.protocol.chain.HashComputer;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.MultiPartyMode;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.sdk.EventSigner;
import io.onde.sdk.multiparty.MultiPartyEventSigner;
import io.onde.sdk.multiparty.MultiPartySignedEvent;
import io.onde.sdk.persistence.ChainHead;
import io.onde.sdk.persistence.ChainHeadStore;
import io.onde.sdk.pro.runtime.EventSink;
import io.onde.sdk.pro.runtime.OndeMetrics;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Annotation-runtime invoker for {@code @OndeProducer}-annotated methods that declare
 * {@code coSigners} or {@code thresholdSigners} (D49.7). Sibling of {@code ProducerInvoker};
 * differs only in the signing aggregation step:
 *
 * <ol>
 *   <li>Materialise the multi-party canonical preimage via {@link
 *       HashComputer#preimageMultiParty}.
 *   <li>For each declared signer alias, resolve the {@link MultiPartyEventSigner} from the
 *       registry and collect its signature (synchronous, in-process).
 *   <li>Aggregate via {@link MultiPartySignedEvent#aggregate} into the canonical signatures list.
 *   <li>Build the {@link OndeEvent} via the multi-party constructor; CAS the chain head; deliver
 *       to the sink.
 * </ol>
 *
 * <p>Per D49.7 the v0.1.0 aggregator is synchronous and in-process. Async / distributed signing
 * workflows are out of scope for this release.
 */
public final class MultiPartyProducerInvoker {

    public static final int DEFAULT_MAX_CAS_RETRIES = 256;

    private final ChainHeadStore headStore;
    private final EventSigner primarySigner;
    private final byte[] primaryFingerprint;
    private final HybridLogicalClock clock;
    private final EventSink sink;
    private final OndeMetrics metrics;
    private final MultiPartySignerRegistry registry;
    private final int maxCasRetries;

    public MultiPartyProducerInvoker(
            ChainHeadStore headStore,
            EventSigner primarySigner,
            byte[] primaryFingerprint,
            HybridLogicalClock clock,
            EventSink sink,
            OndeMetrics metrics,
            MultiPartySignerRegistry registry) {
        this(
                headStore,
                primarySigner,
                primaryFingerprint,
                clock,
                sink,
                metrics,
                registry,
                DEFAULT_MAX_CAS_RETRIES);
    }

    MultiPartyProducerInvoker(
            ChainHeadStore headStore,
            EventSigner primarySigner,
            byte[] primaryFingerprint,
            HybridLogicalClock clock,
            EventSink sink,
            OndeMetrics metrics,
            MultiPartySignerRegistry registry,
            int maxCasRetries) {
        this.headStore = Objects.requireNonNull(headStore, "headStore");
        this.primarySigner = Objects.requireNonNull(primarySigner, "primarySigner");
        this.primaryFingerprint =
                Objects.requireNonNull(primaryFingerprint, "primaryFingerprint").clone();
        if (this.primaryFingerprint.length != 32) {
            throw new IllegalArgumentException(
                    "primaryFingerprint must be 32 bytes, got "
                            + this.primaryFingerprint.length);
        }
        this.clock = Objects.requireNonNull(clock, "clock");
        this.sink = Objects.requireNonNull(sink, "sink");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.registry = Objects.requireNonNull(registry, "registry");
        if (maxCasRetries <= 0) {
            throw new IllegalArgumentException(
                    "maxCasRetries must be positive: " + maxCasRetries);
        }
        this.maxCasRetries = maxCasRetries;
    }

    /**
     * Invoke a multi-party {@code @OndeProducer} call. The {@code coSignerAliases} are the
     * additional signers whose signatures must all be collected (REQUIRED_ALL) when
     * {@code thresholdRequired == 0}; otherwise THRESHOLD with the given M-of-N quorum.
     *
     * @param producerId producer chain id
     * @param shardId shard within the producer
     * @param schemaHash 32-byte schema fingerprint
     * @param payload serialised payload bytes
     * @param coSignerAliases ordered list of co-signer aliases (resolved via the registry)
     * @param thresholdRequired 0 for REQUIRED_ALL; positive for THRESHOLD M-of-N (M = the value)
     * @return the signed multi-party {@link OndeEvent} that landed on the chain
     * @throws MultiPartyTimeoutException when an alias is not registered (synchronous case)
     */
    public OndeEvent invoke(
            String producerId,
            int shardId,
            byte[] schemaHash,
            byte[] payload,
            List<String> coSignerAliases,
            int thresholdRequired)
            throws Exception {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(schemaHash, "schemaHash");
        Objects.requireNonNull(payload, "payload");
        Objects.requireNonNull(coSignerAliases, "coSignerAliases");
        if (coSignerAliases.isEmpty()) {
            throw new IllegalArgumentException(
                    "MultiPartyProducerInvoker requires at least one co-signer; for"
                            + " single-party events use ProducerInvoker.");
        }
        // Resolve all co-signers up-front so we fail fast if any alias is missing.
        List<MultiPartyEventSigner> coSigners = new ArrayList<>(coSignerAliases.size());
        List<byte[]> additionalSignerFps = new ArrayList<>(coSignerAliases.size());
        for (String alias : coSignerAliases) {
            MultiPartyEventSigner s = registry.require(alias);
            coSigners.add(s);
            additionalSignerFps.add(s.signerFingerprint());
        }
        MultiPartyMode mode =
                thresholdRequired == 0 ? MultiPartyMode.REQUIRED_ALL : MultiPartyMode.THRESHOLD;
        long startNanos = System.nanoTime();
        try {
            for (int attempt = 0; attempt < maxCasRetries; attempt++) {
                ChainHead prev =
                        headStore.getHead(producerId, shardId).orElse(ChainHead.GENESIS);
                long hlc = clock.now();
                byte[] preimage =
                        HashComputer.preimageMultiParty(
                                prev.hash(),
                                hlc,
                                schemaHash,
                                primaryFingerprint,
                                mode,
                                additionalSignerFps,
                                thresholdRequired,
                                payload,
                                List.of());
                EventHash newHash =
                        HashComputer.computeHashMultiParty(
                                prev.hash(),
                                hlc,
                                schemaHash,
                                primaryFingerprint,
                                mode,
                                additionalSignerFps,
                                thresholdRequired,
                                payload,
                                List.of());
                // Primary signs first; then collect each co-signer's signature.
                byte[] primarySig = primarySigner.sign(preimage);
                Map<byte[], byte[]> sigMap = new LinkedHashMap<>();
                sigMap.put(primaryFingerprint, primarySig);
                for (MultiPartyEventSigner s : coSigners) {
                    byte[] fp = s.signerFingerprint();
                    byte[] sig = s.signAsSigner(preimage);
                    sigMap.put(fp, sig);
                }
                // For THRESHOLD mode: at this point all co-signers signed; the actual on-disk
                // event MAY include only a subset. v0.1.0 collects ALL signatures (sync,
                // in-process); the "subset" semantics matter at verification time, not at
                // signing. Emit the full set; THRESHOLD with N == M is the same as REQUIRED_ALL
                // semantically, just with the THRESHOLD indicator byte preserved in the preimage.
                MultiPartySignedEvent agg =
                        MultiPartySignedEvent.aggregate(
                                mode == MultiPartyMode.REQUIRED_ALL
                                        ? MultiPartySignedEvent.Mode.REQUIRED_ALL
                                        : MultiPartySignedEvent.Mode.THRESHOLD,
                                primaryFingerprint,
                                additionalSignerFps,
                                thresholdRequired,
                                sigMap);
                List<byte[]> orderedSigs = agg.orderedSignatures();
                OndeEvent event =
                        new OndeEvent(
                                newHash,
                                prev.hash(),
                                hlc,
                                schemaHash,
                                primaryFingerprint,
                                payload,
                                orderedSigs.get(0),
                                List.of(),
                                mode,
                                additionalSignerFps,
                                orderedSigs,
                                thresholdRequired);
                ChainHead next = new ChainHead(newHash, prev.producerSeq() + 1, hlc);
                if (headStore.compareAndSwap(producerId, shardId, prev, next)) {
                    sink.accept(event);
                    metrics.recordProducerInvocation(
                            producerId, System.nanoTime() - startNanos, true);
                    return event;
                }
                metrics.recordProducerCasRetry(producerId);
                Thread.yield();
            }
            metrics.recordProducerInvocation(
                    producerId, System.nanoTime() - startNanos, false);
            throw new IllegalStateException(
                    "MultiPartyProducerInvoker.invoke gave up after "
                            + maxCasRetries
                            + " CAS attempts on producer "
                            + producerId
                            + "/"
                            + shardId);
        } catch (Exception e) {
            metrics.recordProducerInvocation(
                    producerId, System.nanoTime() - startNanos, false);
            throw e;
        }
    }
}
