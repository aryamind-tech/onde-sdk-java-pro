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
import io.onde.protocol.lifecycle.AggregationPartialCodec;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Production {@link PartialAggregationEmitter} (D44.5 / D44.8 / D44.9, prompt 09.07.1.3 — closes
 * F-18). Encodes the post-checkpoint {@link PartialState} via
 * {@link AggregationPartialCodec#encode(String, byte[], java.util.List, byte[])} and writes the
 * resulting {@code AggregationPartial} payload onto a producer chain via the supplied {@link
 * LifecycleEmitterFn} — typically {@code OndeRuntime::emitLifecycle} (the seam shipped in 09.07.1.1
 * for the F-16 closures).
 *
 * <h2>D44.8 — checkpoint-then-emit ordering</h2>
 *
 * <p>The processor calls this emitter ONLY after {@link PartialAggregationStore#put(PartialState)}
 * returns successfully. Emit failures are caught here and logged at WARNING; the processor sees a
 * normal return and continues accepting inputs. The checkpoint is the authoritative durable state;
 * the lifecycle event is observation. This mirrors the F-17 {@code DefaultStoreAnchorEmitter}
 * failure-mode contract (D50.7).
 *
 * <h2>D44.9 — restart-replay byte-determinism</h2>
 *
 * <p>The {@code AggregationPartial} payload bytes are deterministic from the {@link PartialState}
 * + the supplied {@code receivedHash}. Specifically:
 *
 * <ul>
 *   <li>{@code aggregation_id} = {@link PartialState#correlationKey()}.
 *   <li>{@code received_hash} = the supplied {@code receivedHash} (from the just-arrived event on
 *       the live path, or the deterministic last folded hash on the recover() replay path).
 *   <li>{@code waiting_for} = the declared input log names NOT YET present in {@code state.received()},
 *       in the processor's declared input order — passed in via the constructor's {@code
 *       declaredInputs} so the same order is reproduced across restarts.
 *   <li>{@code partial_state} = {@link PartialAggregationStore#encodeForTest(PartialState)} — the
 *       internal codec used for the on-disk RocksDB format. Reusing the same codec means a verifier
 *       reads the lifecycle event and reconstructs the same {@link PartialState} the producer
 *       checkpointed.
 * </ul>
 *
 * <p>The byte-identity guarantee is on the {@code AggregationPartial} proto bytes, NOT on the
 * surrounding {@code OndeEvent} envelope's HLC (which is sourced from
 * {@link io.onde.sdk.pro.runtime.OndeRuntime#clock()} at emit time and is therefore non-deterministic
 * across restart). Verifier downstream-duplicate detection compares the proto payload, not the
 * envelope HLC.
 */
public final class DefaultPartialAggregationEmitter implements PartialAggregationEmitter {

    private static final Logger LOG =
            Logger.getLogger(DefaultPartialAggregationEmitter.class.getName());

    /**
     * Functional interface matching {@code OndeRuntime#emitLifecycle(byte[], byte[])}. Declared
     * here as a SAM so the emitter has no compile-time dependency on the runtime class — tests can
     * pass any capture function.
     */
    @FunctionalInterface
    public interface LifecycleEmitterFn {
        OndeEvent emit(byte[] schemaHash, byte[] payload) throws Exception;
    }

    private final List<String> declaredInputs;
    private final LifecycleEmitterFn lifecycleEmitter;

    /**
     * @param declaredInputs the declared input log names of the owning {@link
     *     AggregationProducerProcessor}, in declaration order. Used to derive the {@code waiting_for}
     *     field of the {@code AggregationPartial} proto.
     * @param lifecycleEmitter typically {@code runtime::emitLifecycle}; the SAM kept here is
     *     dependency-free so the emitter is unit-testable without an {@code OndeRuntime}.
     */
    public DefaultPartialAggregationEmitter(
            List<String> declaredInputs, LifecycleEmitterFn lifecycleEmitter) {
        this.declaredInputs = List.copyOf(Objects.requireNonNull(declaredInputs, "declaredInputs"));
        this.lifecycleEmitter = Objects.requireNonNull(lifecycleEmitter, "lifecycleEmitter");
    }

    @Override
    public void emitPartial(PartialState checkpointed, EventHash receivedHash) {
        Objects.requireNonNull(checkpointed, "checkpointed");
        Objects.requireNonNull(receivedHash, "receivedHash");
        try {
            byte[] payload =
                    AggregationPartialCodec.encode(
                            checkpointed.correlationKey(),
                            receivedHash.toByteArray(),
                            waitingForBytes(checkpointed),
                            PartialAggregationStore.encodeForTest(checkpointed));
            lifecycleEmitter.emit(LifecycleSchemaHashes.AGGREGATION_PARTIAL, payload);
        } catch (Exception e) {
            // D44.8 — emit failure MUST NOT abort the aggregation step. The checkpoint is the
            // authoritative durable state; the lifecycle emission is observation. Log at WARNING
            // so operator dashboards surface the gap; return normally so the processor continues.
            LOG.log(
                    Level.WARNING,
                    e,
                    () ->
                            "aggregation.partial emission failed for correlationKey="
                                    + checkpointed.correlationKey()
                                    + " receivedHash="
                                    + receivedHash.toHex()
                                    + " — checkpoint is durable; emission gap recorded only");
        }
    }

    /**
     * Compute the deterministic {@code waiting_for} list: the declared input log names not yet
     * present in {@code state.received()}, in the processor's declared input order. Encoded as
     * UTF-8 bytes per the {@link AggregationPartialCodec} contract.
     */
    private List<byte[]> waitingForBytes(PartialState state) {
        Set<String> received = new LinkedHashSet<>(state.received().keySet());
        List<byte[]> out = new ArrayList<>();
        for (String name : declaredInputs) {
            if (!received.contains(name)) {
                out.add(name.getBytes(StandardCharsets.UTF_8));
            }
        }
        return out;
    }
}
