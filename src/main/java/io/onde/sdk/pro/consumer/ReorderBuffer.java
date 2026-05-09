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
import java.util.Collection;

/**
 * Causal-ordering reorder buffer for {@code @OndeConsumer(ordering = Ordering.CAUSAL)} (D44.2,
 * 09.08). Holds events whose declared causal predecessors have not yet been delivered to the
 * downstream consumer, and releases them — in causal order — once those predecessors arrive.
 * Enforces invariant I6 by ensuring the consumer never sees event {@code B} before event
 * {@code A} when {@code B.intendedAfter} references {@code A.hash}.
 *
 * <h2>Why an interface (D44.2)</h2>
 *
 * <p>The reorder mechanism is separated from the eviction policy and from the underlying caching
 * primitive. v0.1.0 ships {@link CaffeineReorderBuffer} (Caffeine-backed with TTL eviction) wired
 * with {@link AnomalyEmittingEvictionPolicy} (emits {@code anomaly.predecessor_missing} events
 * and delivers the original event with an anomaly flag). Future implementations — in-memory
 * unbounded, Guava cache, custom — plug in without re-architecting the consumer dispatcher.
 *
 * <h2>Eviction contract — never silent drop on TTL</h2>
 *
 * <p>Per D44.2: "Don't drop events on ReorderBuffer TTL expiry. Anomaly + delivery is the
 * contract; dropping is silent data loss." Implementations route TTL-expired events through their
 * configured {@link BufferEvictionPolicy}; the default policy is
 * {@link AnomalyEmittingEvictionPolicy} which returns
 * {@link EvictionAction#DELIVER_WITH_ANOMALY}.
 *
 * <h2>Threading</h2>
 *
 * <p>Implementations MUST be safe for concurrent {@link #add} from multiple consumer threads.
 * {@link #drain} can run concurrently with {@link #add}. {@link #evictExpired} is typically
 * driven by a single eviction thread.
 */
public interface ReorderBuffer {

    /**
     * Park {@code event} until every predecessor in {@code event.intendedAfter()} has been seen
     * via {@link #drain}. If every predecessor is already delivered, the event is released
     * immediately by the next {@link #drain} call (or by an internal fast-path that skips the
     * buffer entirely — implementation-defined).
     */
    void add(OndeEvent event);

    /**
     * Notify the buffer that {@code predecessorHash} has been delivered downstream. Returns the
     * collection of buffered events whose remaining missing-dep set just became empty — caller
     * delivers these in iteration order. The returned collection MAY be empty.
     */
    Collection<OndeEvent> drain(byte[] predecessorHash);

    /**
     * Sweep entries whose TTL has elapsed and route each through the configured
     * {@link BufferEvictionPolicy}. Returns a summary of the actions taken (count by action).
     * Implementations MAY perform incremental eviction (Caffeine's lazy expiry); calling
     * {@code evictExpired} forces an immediate sweep.
     */
    EvictionResult evictExpired();

    /** Number of events currently parked in the buffer. */
    int pendingCount();

    /** Convenience overload for {@link #drain(byte[])} that takes an {@link EventHash}. */
    default Collection<OndeEvent> drain(EventHash predecessorHash) {
        return drain(predecessorHash.toByteArray());
    }
}
