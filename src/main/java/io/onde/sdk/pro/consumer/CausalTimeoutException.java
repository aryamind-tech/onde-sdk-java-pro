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
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Thrown when a buffered event's declared causal predecessors fail to arrive within the reorder
 * buffer's TTL and the consumer was configured with {@code FAIL_FAST}. Surfaces the timed-out event
 * and the still-missing dependency hashes so the operator can correlate against the producer side
 * of the broken chain.
 *
 * <p>This is the "no partial decision" mode from T10 §7.3 — financial workflows where delivering B
 * without A having materialised is not acceptable. The mirror configuration, {@code SKIP_TO_AUDIT},
 * never raises this exception; instead the event is surfaced via the audit hook with a warning
 * flag.
 *
 * <p>Carries {@link OndeEvent} and {@link EventHash} payloads but does not inherit a wire-level
 * cause — the proximate cause is "no event with hash X was observed in the buffer's TTL window",
 * which is fully expressed by the message and accessors. Wrapping a placeholder cause would only
 * obscure the diagnostic.
 */
public final class CausalTimeoutException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final transient OndeEvent event;
    private final transient List<EventHash> missingDependencies;
    private final Duration ttl;

    /**
     * @param event the event that timed out waiting for its predecessors
     * @param missingDependencies hashes from {@code event.intendedAfter()} that never arrived
     * @param ttl the buffer TTL that elapsed without all predecessors satisfied
     */
    public CausalTimeoutException(
            OndeEvent event, List<EventHash> missingDependencies, Duration ttl) {
        super(buildMessage(event, missingDependencies, ttl));
        this.event = Objects.requireNonNull(event, "event");
        this.missingDependencies = List.copyOf(missingDependencies);
        this.ttl = Objects.requireNonNull(ttl, "ttl");
    }

    /** The event that timed out in the reorder buffer. */
    public OndeEvent event() {
        return event;
    }

    /** Predecessors declared on the event that were not delivered before the TTL fired. */
    public List<EventHash> missingDependencies() {
        return missingDependencies;
    }

    /** The TTL that elapsed before the predecessors were satisfied. */
    public Duration ttl() {
        return ttl;
    }

    private static String buildMessage(
            OndeEvent event, List<EventHash> missingDependencies, Duration ttl) {
        return "causal timeout — event "
                + event.hash()
                + " waited "
                + ttl
                + " for "
                + missingDependencies.size()
                + " missing predecessor(s); reorder buffer TTL expired";
    }
}
