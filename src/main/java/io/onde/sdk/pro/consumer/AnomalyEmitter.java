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
import java.util.List;

/**
 * Emits {@code anomaly.predecessor_missing} events to the consumer's correction audit log when
 * the {@link AnomalyEmittingEvictionPolicy} fires (D44.2 / 09.08). Decoupled from the policy and
 * from the buffer so callers can wire emission to any sink — a chain on the consumer's
 * {@code ProducerContext}, an in-memory test recorder, a no-op for tests that don't care.
 */
public interface AnomalyEmitter {

    /**
     * Emit an anomaly notification for {@code event} indicating that {@code missingPredecessors}
     * never arrived within the buffer's TTL. The event will still be delivered to the consumer
     * (per {@link EvictionAction#DELIVER_WITH_ANOMALY}); this notification is the operator-
     * visible side-channel that records "the consumer received this event but its causal
     * predecessors are missing".
     *
     * <p>Implementations MUST NOT throw on emission failure — a sink that can't write the
     * anomaly should log internally and fail open. Throwing would block delivery of the original
     * event and amplify the upstream failure into a consumer-side outage.
     */
    void emitPredecessorMissing(OndeEvent event, List<byte[]> missingPredecessors);

    /** No-op emitter — useful for tests and for consumers that route anomalies elsewhere. */
    AnomalyEmitter NO_OP = (event, missing) -> {};
}
