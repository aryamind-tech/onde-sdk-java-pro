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

/**
 * Emission seam for the {@code aggregation.partial} lifecycle event (D44.5 / D44.8 / D44.9, prompt
 * 09.07.1.3 — closes F-18).
 *
 * <p>Invoked by {@link AggregationProducerProcessor} immediately AFTER a partial-state checkpoint
 * has durably persisted in {@link PartialAggregationStore}. The implementation encodes the partial
 * via {@code io.onde.protocol.lifecycle.AggregationPartialCodec} and writes it to a producer chain
 * as an ordinary chain leaf (mirroring the {@code DefaultStoreAnchorEmitter} pattern from
 * 09.07.1.2 — D50.7).
 *
 * <h2>D44.8 — checkpoint-then-emit ordering</h2>
 *
 * <p>The processor calls {@link #emitPartial(PartialState, EventHash)} ONLY after {@link
 * PartialAggregationStore#put(PartialState)} returns successfully. The checkpoint is the
 * authoritative durable state; the lifecycle emission is observation. An emit failure MUST NOT
 * abort the aggregation step — implementations log/meter the failure and return normally so the
 * processor can continue accepting inputs.
 *
 * <h2>D44.9 — restart-replay byte determinism</h2>
 *
 * <p>The codec inputs derived from a given {@link PartialState} are required to be deterministic:
 * a restart that re-loads the same partial from RocksDB and re-emits MUST produce a byte-identical
 * payload. This is what lets downstream verifiers treat a duplicate emission as a no-op rather
 * than a chain divergence. {@link PartialState#foldedInputHashes()} sorts received-input hashes
 * lexicographically; the just-received-hash argument is supplied by the processor and is
 * deterministic from the input event itself ({@link io.onde.protocol.event.OndeEvent#hash()}).
 */
@FunctionalInterface
public interface PartialAggregationEmitter {

    /**
     * Emit a single {@code aggregation.partial} lifecycle event reflecting the post-checkpoint
     * state of one in-flight aggregation window.
     *
     * @param checkpointed the partial state as just persisted by {@link PartialAggregationStore}
     * @param receivedHash the chain hash of the input event whose arrival triggered this
     *     checkpoint (the {@code received_hash} field of the {@code AggregationPartial} proto). On
     *     {@link AggregationProducerProcessor#recover()} replay paths, the processor passes the
     *     deterministic {@link PartialState#foldedInputHashes() last folded input hash} so the
     *     re-emission is byte-identical to the original.
     */
    void emitPartial(PartialState checkpointed, EventHash receivedHash);

    /**
     * No-op emitter — used as the default when no lifecycle wiring has been configured on the
     * processor builder. Customers integrating the aggregation runtime without an
     * aggregator-chain {@code ProducerContext} keep the pre-09.07.1.3 behaviour (chain writes
     * only, no lifecycle emission). See {@link DefaultPartialAggregationEmitter} for the
     * production path.
     */
    static PartialAggregationEmitter noop() {
        return (state, receivedHash) -> {
            // no-op
        };
    }
}
