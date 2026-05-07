package io.onde.sdk.pro.aggregation;

import io.onde.protocol.event.OndeEvent;
import java.util.Map;

/**
 * User computation invoked once per complete aggregation window. The framework collects every
 * declared input for a correlation key, then calls {@link #aggregate(Map)} with the events keyed by
 * the input log name from which they arrived. The handler returns the output payload bytes; the
 * framework wraps them in a producer write and handles the rest — idempotency token, intendedAfter,
 * dedup-aware commit.
 *
 * <p>Implementations must be deterministic with respect to inputs: given the same set of input
 * events, the returned bytes must be identical. Determinism is what makes the framework's
 * exactly-once guarantee meaningful — on crash recovery the handler is re-invoked, and only
 * deterministic output produces a stable idempotency token. Non-determinism would still be safe
 * (the dedup table swallows the duplicate) but the redundant work is wasted.
 */
@FunctionalInterface
public interface AggregationHandler {

    /**
     * @param inputs map of input log name → the event that arrived from that log for the current
     *     window. The map is iteration-stable in the order inputs were declared.
     * @return the output event payload to be written to the configured output log.
     */
    byte[] aggregate(Map<String, OndeEvent> inputs);
}
