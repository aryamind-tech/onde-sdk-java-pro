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

    /** Immutable snapshot of per-producer counters. */
    public record ProducerStats(
            long invocations, long successes, long casRetries, long totalLatencyNanos) {}

    /** Immutable snapshot of per-consumer counters. */
    public record ConsumerStats(long invocations, long errors) {}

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

    /** Mutable per-id counter — kept package-private so Spring tag-aware counters can subclass. */
    private static final class Counter {
        final AtomicLong invocations = new AtomicLong();
        final AtomicLong successes = new AtomicLong();
        final AtomicLong casRetries = new AtomicLong();
        final AtomicLong totalLatencyNanos = new AtomicLong();
        final AtomicLong errors = new AtomicLong();
    }
}
