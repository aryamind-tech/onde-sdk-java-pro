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
package io.onde.sdk.pro.runtime;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lightweight metrics holder for the annotation runtime (D47, prompt 09.11). PUBLIC API — the
 * Spring Boot starter exposes these to Micrometer; non-Spring callers can poll the snapshot
 * methods directly.
 *
 * <p>v0.1.0 surface is deliberately small: per-producer invocation count, success count, CAS-
 * retry count, cumulative latency; per-consumer invocation count + error count. Richer dashboards
 * (per-producer histograms, latency percentiles, per-method tags) ship via the Spring Boot
 * Micrometer integration which wraps this holder in tag-aware counters.
 *
 * <p>Thread-safe — backing maps are concurrent and per-key counters are atomic.
 */
public final class OndeMetrics {

    private final Map<String, Counter> producerCounters = new ConcurrentHashMap<>();
    private final Map<String, Counter> consumerCounters = new ConcurrentHashMap<>();
    private final Map<String, SinkCounter> sinkCounters = new ConcurrentHashMap<>();

    /** Immutable snapshot of per-producer counters. */
    public record ProducerStats(
            long invocations, long successes, long casRetries, long totalLatencyNanos) {}

    /** Immutable snapshot of per-consumer counters. */
    public record ConsumerStats(long invocations, long errors) {}

    /**
     * Immutable snapshot of per-sink resilience counters (D54.9, prompt 09.07.3). {@code
     * circuitState} is the most recent {@code CircuitBreaker.State} name observed (or {@code
     * "UNKNOWN"} if no transition has been recorded yet — the breaker may still be in {@code
     * CLOSED} per the Resilience4j default; {@code UNKNOWN} just means this metrics holder has not
     * yet been notified).
     */
    public record SinkStats(
            long retrySuccesses, long retryFailures, long timeouts, String circuitState) {}

    /** Record a producer invocation outcome. */
    public void recordProducerInvocation(String producerId, long latencyNanos, boolean success) {
        Counter c = producerCounters.computeIfAbsent(producerId, k -> new Counter());
        c.invocations.incrementAndGet();
        if (success) {
            c.successes.incrementAndGet();
        }
        c.totalLatencyNanos.addAndGet(Math.max(0L, latencyNanos));
    }

    /** Record a single CAS-retry round inside a producer invocation. */
    public void recordProducerCasRetry(String producerId) {
        Counter c = producerCounters.computeIfAbsent(producerId, k -> new Counter());
        c.casRetries.incrementAndGet();
    }

    /** Record a consumer-method invocation. */
    public void recordConsumerInvocation(String consumerId) {
        Counter c = consumerCounters.computeIfAbsent(consumerId, k -> new Counter());
        c.invocations.incrementAndGet();
    }

    /** Record a consumer-method exception. */
    public void recordConsumerError(String consumerId) {
        Counter c = consumerCounters.computeIfAbsent(consumerId, k -> new Counter());
        c.errors.incrementAndGet();
    }

    /** Snapshot of stats for {@code producerId}; zero values if no calls were ever recorded. */
    public ProducerStats snapshotProducer(String producerId) {
        Counter c = producerCounters.get(producerId);
        if (c == null) {
            return new ProducerStats(0, 0, 0, 0);
        }
        return new ProducerStats(
                c.invocations.get(),
                c.successes.get(),
                c.casRetries.get(),
                c.totalLatencyNanos.get());
    }

    /** Snapshot of stats for {@code consumerId}; zero values if no calls were ever recorded. */
    public ConsumerStats snapshotConsumer(String consumerId) {
        Counter c = consumerCounters.get(consumerId);
        if (c == null) {
            return new ConsumerStats(0, 0);
        }
        return new ConsumerStats(c.invocations.get(), c.errors.get());
    }

    // ---------------------------------------------------------------------
    // Resilience counters for the customer-opt-in EventSink decorator
    // (D54.9, prompt 09.07.3). All three counters key on a customer-supplied
    // sinkId so multiple decorated sinks (e.g. "primary-store-grpc",
    // "audit-webhook") aggregate independently. The Spring Boot starter's
    // Micrometer wrapper re-exposes these as
    //   onde_sdk_grpc_retries_total{sink_id=…,outcome=success|failed}
    //   onde_sdk_grpc_circuit_breaker_state{sink_id=…,state=closed|open|half_open}
    //   onde_sdk_grpc_timeouts_total{sink_id=…}
    // matching the metric-name surface specified in prompt 09.05.
    // ---------------------------------------------------------------------

    /**
     * Record a retry-attempt outcome for the decorated sink {@code sinkId}. A "successful retry"
     * means the call eventually succeeded after at least one retry attempt; a "failed retry" means
     * the retry budget was exhausted. Calls that succeed on the first try are NOT recorded here —
     * the decorator only emits an event when a retry actually fired.
     */
    public void recordSinkRetry(String sinkId, boolean success) {
        SinkCounter c = sinkCounters.computeIfAbsent(sinkId, k -> new SinkCounter());
        if (success) {
            c.retrySuccesses.incrementAndGet();
        } else {
            c.retryFailures.incrementAndGet();
        }
    }

    /**
     * Record a per-attempt timeout for the decorated sink {@code sinkId}. Each timeout is one
     * counter increment regardless of whether the retry budget eventually recovered.
     */
    public void recordSinkTimeout(String sinkId) {
        SinkCounter c = sinkCounters.computeIfAbsent(sinkId, k -> new SinkCounter());
        c.timeouts.incrementAndGet();
    }

    /**
     * Record a circuit-breaker state transition for the decorated sink {@code sinkId}. The
     * snapshot keeps only the most recent {@code toState}; the historical transition trace is not
     * retained inside this lightweight holder. Operators wanting a historical view should subscribe
     * to the underlying {@code CircuitBreaker.EventPublisher} directly (or use the Spring Boot
     * starter's Micrometer integration which records gauges per state).
     */
    public void recordSinkCircuitBreakerTransition(String sinkId, String fromState, String toState) {
        SinkCounter c = sinkCounters.computeIfAbsent(sinkId, k -> new SinkCounter());
        c.lastCircuitState = toState == null ? "UNKNOWN" : toState;
    }

    /** Snapshot of resilience stats for {@code sinkId}; zero values + UNKNOWN state if absent. */
    public SinkStats snapshotSink(String sinkId) {
        SinkCounter c = sinkCounters.get(sinkId);
        if (c == null) {
            return new SinkStats(0, 0, 0, "UNKNOWN");
        }
        return new SinkStats(
                c.retrySuccesses.get(),
                c.retryFailures.get(),
                c.timeouts.get(),
                c.lastCircuitState);
    }

    /** Mutable per-id counter — kept package-private so Spring tag-aware counters can subclass. */
    private static final class Counter {
        final AtomicLong invocations = new AtomicLong();
        final AtomicLong successes = new AtomicLong();
        final AtomicLong casRetries = new AtomicLong();
        final AtomicLong totalLatencyNanos = new AtomicLong();
        final AtomicLong errors = new AtomicLong();
    }

    /** Mutable per-sink-id counter for the resilience decorator (D54.9, prompt 09.07.3). */
    private static final class SinkCounter {
        final AtomicLong retrySuccesses = new AtomicLong();
        final AtomicLong retryFailures = new AtomicLong();
        final AtomicLong timeouts = new AtomicLong();
        // Plain volatile assignment — single writer per state-transition event from
        // CircuitBreaker.EventPublisher (Resilience4j publishes serially), readers see the
        // most recent name. No CAS required.
        volatile String lastCircuitState = "UNKNOWN";
    }
}
