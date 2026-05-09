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

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Default {@link BufferEvictionPolicy} for v0.1.0 (D44.2 / 09.08). When a buffered event's TTL
 * elapses before all its predecessors arrive, this policy:
 *
 * <ol>
 *   <li>Emits an {@code anomaly.predecessor_missing} event via the configured
 *       {@link AnomalyEmitter} so operators see the missing-predecessor condition surface.
 *   <li>Returns {@link EvictionAction#DELIVER_WITH_ANOMALY} via an {@link EvictionResult}, which
 *       the dispatcher uses to deliver the original event to the downstream consumer.
 * </ol>
 *
 * <p>This is the v0.1.0 contract: anomaly + delivery. Per D44.2 anti-pattern, dropping the event
 * silently is data loss and is NOT this policy's behaviour. Customers that need a different
 * trade-off can plug a different {@link BufferEvictionPolicy} into their {@link ReorderBuffer}
 * implementation.
 */
public final class AnomalyEmittingEvictionPolicy implements BufferEvictionPolicy {

    private final AnomalyEmitter emitter;

    public AnomalyEmittingEvictionPolicy(AnomalyEmitter emitter) {
        this.emitter = Objects.requireNonNull(emitter, "emitter");
    }

    /** Convenience factory using {@link AnomalyEmitter#NO_OP} — useful for tests. */
    public static AnomalyEmittingEvictionPolicy withNoOpEmitter() {
        return new AnomalyEmittingEvictionPolicy(AnomalyEmitter.NO_OP);
    }

    @Override
    public EvictionResult onTimeout(OndeEvent event) {
        Objects.requireNonNull(event, "event");
        // Compute missing-predecessor list as the event's intended_after — the policy doesn't
        // distinguish between "all predecessors missing" and "some predecessors missing"; the
        // original event went into the buffer because at least one was missing, and at TTL
        // expiry we surface the full intended_after set rather than tracking which subset was
        // outstanding (caller can intersect with their delivered-set if desired).
        List<byte[]> missing = new ArrayList<>(event.intendedAfter().size());
        for (EventHash hash : event.intendedAfter()) {
            missing.add(hash.toByteArray());
        }
        emitter.emitPredecessorMissing(event, missing);
        return EvictionResult.anomalyDelivered(event);
    }
}
