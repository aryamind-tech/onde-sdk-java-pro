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
package io.onde.sdk.pro.compound;

import io.onde.protocol.compound.CompoundEventCodec;
import io.onde.protocol.compound.CompoundEventCodec.SubEventInput;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.producer.WriteResult;
import io.onde.sdk.compound.CompoundEvent;
import io.onde.sdk.pro.causal.CausalContext;
import io.onde.sdk.pro.producer.EventProducer;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Fluent builder for {@link CompoundEvent} writes (T22, prompt 03.05). The builder accumulates
 * sub-events in insertion order; {@link #send()} encodes them as one {@link
 * io.onde.protocol.compound.proto.CompoundPayload}, hands the bytes to the underlying {@link
 * io.onde.store.producer.ProducerContext}, and the standard single-CAS commit path gives the atomic
 * semantics — either every sub-event is on the chain, or none of them.
 *
 * <p>Usage:
 *
 * <pre>{@code
 * CompoundEvent compound =
 *     producer.writeCompound()
 *         .sub("order.approved",    orderPayload)
 *         .sub("email.queued",       emailPayload)
 *         .sub("inventory.reserved", inventoryPayload)
 *         .send();
 *
 * compound.subEvents().forEach(sub -> {
 *     switch (sub.eventType()) {
 *         case "order.approved":    handleApproved(sub);    break;
 *         case "email.queued":       handleEmailQueued(sub); break;
 *         case "inventory.reserved": handleReserved(sub);    break;
 *     }
 * });
 * }</pre>
 *
 * <h2>Causal predecessors</h2>
 *
 * <p>Like {@link io.onde.sdk.pro.producer.EventProducer.WriteRequestBuilder}, the compound builder
 * folds in {@link CausalContext#currentCausalHashes()} when {@link #intendedAfter} is not called
 * explicitly. Pass {@link io.onde.protocol.compound.SubEventReference#toEventHash()} to declare
 * causal dependence on a specific sub-event of an upstream compound — the synthetic 32-byte hash
 * fits the regular {@code intendedAfter} list without changing chain semantics.
 *
 * <h2>Threading</h2>
 *
 * <p>The builder is not thread-safe — construct one per write. The single-writer constraint
 * inherited from {@link io.onde.store.producer.ProducerContext} still applies at {@code send()}.
 */
public final class CompoundWriteBuilder {

    private final EventProducer producer;
    private final List<SubEventInput> subs = new ArrayList<>();
    private byte[] idempotencyToken;
    private List<EventHash> intendedAfter;
    private boolean intendedAfterExplicit;

    public CompoundWriteBuilder(EventProducer producer) {
        this.producer = Objects.requireNonNull(producer, "producer");
    }

    /** Append a sub-event. The {@code eventType} naming is application-defined. */
    public CompoundWriteBuilder sub(String eventType, byte[] payload) {
        subs.add(new SubEventInput(eventType, payload));
        return this;
    }

    /** Optional dedup token — applies to the compound as a whole, not per sub-event. */
    public CompoundWriteBuilder idempotencyToken(byte[] token) {
        this.idempotencyToken = token;
        return this;
    }

    /** Explicit causal predecessors. See class javadoc for sub-event references. */
    public CompoundWriteBuilder intendedAfter(EventHash... hashes) {
        Objects.requireNonNull(hashes, "hashes");
        return intendedAfter(List.of(hashes));
    }

    /** {@inheritDoc} */
    public CompoundWriteBuilder intendedAfter(List<EventHash> hashes) {
        Objects.requireNonNull(hashes, "hashes");
        this.intendedAfter = List.copyOf(hashes);
        this.intendedAfterExplicit = true;
        return this;
    }

    /**
     * Encode the accumulated sub-events as one CompoundPayload and commit a single chain entry.
     * Returns the freshly-written compound. If {@link #idempotencyToken} matches a prior write and
     * the prior was a compound, the prior compound is returned and no new event is appended; if the
     * prior write was a regular event under the same token, an {@link IllegalStateException}
     * surfaces (sharing dedup tokens between regular and compound writes is a programming error —
     * the chain entry types are not interchangeable).
     */
    public CompoundEvent send() throws IOException {
        if (subs.isEmpty()) {
            throw new IllegalStateException(
                    "compound must contain at least one sub-event — call .sub(...) at least once");
        }
        byte[] compoundPayload = CompoundEventCodec.encode(subs);
        List<EventHash> resolved =
                intendedAfterExplicit ? intendedAfter : CausalContext.currentCausalHashes();
        WriteResult result =
                producer.context().writeEvent(compoundPayload, idempotencyToken, resolved);
        if (result instanceof WriteResult.Written written) {
            return CompoundEvent.from(written.event())
                    .orElseThrow(
                            () ->
                                    new IllegalStateException(
                                            "compound write produced an event whose payload does"
                                                    + " not decode as a compound — encoder/decoder"
                                                    + " disagree, which is a build error"));
        }
        if (result instanceof WriteResult.Deduplicated dedup) {
            // Walk back to the prior event and confirm it was itself a compound.
            OndeEvent priorEvent = lookup(dedup.eventHash());
            return CompoundEvent.from(priorEvent)
                    .orElseThrow(
                            () ->
                                    new IllegalStateException(
                                            "idempotency token "
                                                    + java.util.HexFormat.of()
                                                            .formatHex(idempotencyToken)
                                                    + " was previously used by a regular (non-"
                                                    + "compound) write; do not reuse tokens across"
                                                    + " kinds"));
        }
        throw new IllegalStateException("unknown WriteResult variant: " + result);
    }

    private OndeEvent lookup(EventHash hash) {
        for (var it = producer.context().events(); it.hasNext(); ) {
            OndeEvent e = it.next();
            if (e.hash().equals(hash)) {
                return e;
            }
        }
        throw new IllegalStateException(
                "dedup index referenced "
                        + hash
                        + " but the chain does not contain that event — invariant I3 broken");
    }
}
