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
package io.onde.sdk.pro.resilience;

import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.core.IntervalFunction;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.timelimiter.TimeLimiterConfig;
import java.time.Duration;

/**
 * Default Resilience4j configuration objects for the SDK customer-opt-in resilience kit
 * (D54.5/D54.7, prompt 09.07.3). The defaults match the original prompt 09.05 § "SDK gRPC client"
 * specification: 3 retries with exponential backoff (100 ms × 2.0), 50 % failure-rate threshold
 * with 80 % slow-call threshold (5 s slow-call duration), 30 s open-state duration, 20-call sliding
 * window, 10 minimum calls, 10 s per-call time limit.
 *
 * <h2>Honest scope note (D54.7)</h2>
 *
 * <p>The SDK does <strong>not</strong> ship a gRPC client in v0.1.0 — there is no {@code
 * OndeClient}, no {@code ManagedChannel}, and no protobuf stub in either {@code onde-sdk-java} or
 * {@code onde-sdk-java-pro}. The SDK integrates with {@code onde-store} in-process via {@link
 * io.onde.store.producer.ProducerContext} and persists chain heads through the embedded RocksDB
 * {@link io.onde.sdk.pro.persistence.internal.EmbeddedChainHeadStore}. This config kit is therefore
 * a <em>forward-compatible primitive</em> for customers who later wire a remote {@link
 * io.onde.sdk.pro.runtime.EventSink} (gRPC, HTTP, Kafka, …) and wrap it with {@link
 * ResilientEventSink}. The class name keeps the {@code Grpc} qualifier to honour the prompt 09.05
 * vocabulary; the kit is gRPC-agnostic and applies equally to any out-of-process sink.
 *
 * <h2>Customer override</h2>
 *
 * <p>Each method returns a fresh Resilience4j config object that callers can either pass straight
 * into {@link ResilientEventSink}'s builder or modify via {@link RetryConfig#from(RetryConfig)},
 * {@link CircuitBreakerConfig#from(CircuitBreakerConfig)}, etc. The defaults are
 * production-friendly; customers tune per their SLA.
 */
public final class DefaultGrpcResilienceConfig {

    /** Default per-call retry budget. Aligned with prompt 09.05 § "SDK gRPC client". */
    public static final int DEFAULT_MAX_ATTEMPTS = 3;

    /** Default initial backoff between retry attempts. */
    public static final Duration DEFAULT_INITIAL_BACKOFF = Duration.ofMillis(100);

    /** Default exponential backoff multiplier. */
    public static final double DEFAULT_BACKOFF_MULTIPLIER = 2.0;

    /** Default failure-rate threshold (percent) at which the circuit breaker opens. */
    public static final float DEFAULT_FAILURE_RATE_THRESHOLD = 50.0f;

    /** Default slow-call rate threshold (percent). */
    public static final float DEFAULT_SLOW_CALL_RATE_THRESHOLD = 80.0f;

    /** Default duration above which a call counts as "slow" for the slow-call ratio. */
    public static final Duration DEFAULT_SLOW_CALL_DURATION = Duration.ofSeconds(5);

    /** Default time the breaker stays open before transitioning to half-open. */
    public static final Duration DEFAULT_WAIT_DURATION_IN_OPEN_STATE = Duration.ofSeconds(30);

    /** Default sliding-window size (in calls). */
    public static final int DEFAULT_SLIDING_WINDOW_SIZE = 20;

    /** Default minimum number of calls before the breaker can compute a failure ratio. */
    public static final int DEFAULT_MINIMUM_NUMBER_OF_CALLS = 10;

    /** Default per-call time limit. */
    public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(10);

    private DefaultGrpcResilienceConfig() {}

    /**
     * Default {@link RetryConfig}: 3 attempts, exponential backoff (100 ms × 2.0), retry only on
     * exceptions classified retryable by {@link RetryableSinkClassifier#isRetryable(Throwable)}.
     */
    public static RetryConfig defaultRetryConfig() {
        IntervalFunction interval =
                IntervalFunction.ofExponentialBackoff(
                        DEFAULT_INITIAL_BACKOFF.toMillis(), DEFAULT_BACKOFF_MULTIPLIER);
        return RetryConfig.custom()
                .maxAttempts(DEFAULT_MAX_ATTEMPTS)
                .intervalFunction(interval)
                .retryOnException(RetryableSinkClassifier::isRetryable)
                .build();
    }

    /**
     * Default {@link CircuitBreakerConfig}: 50 % failure-rate threshold, 80 % slow-call threshold
     * (5 s), 30 s open-state, 20-call sliding window, 10 minimum calls.
     */
    public static CircuitBreakerConfig defaultCircuitBreakerConfig() {
        return CircuitBreakerConfig.custom()
                .failureRateThreshold(DEFAULT_FAILURE_RATE_THRESHOLD)
                .slowCallRateThreshold(DEFAULT_SLOW_CALL_RATE_THRESHOLD)
                .slowCallDurationThreshold(DEFAULT_SLOW_CALL_DURATION)
                .waitDurationInOpenState(DEFAULT_WAIT_DURATION_IN_OPEN_STATE)
                .slidingWindowSize(DEFAULT_SLIDING_WINDOW_SIZE)
                .minimumNumberOfCalls(DEFAULT_MINIMUM_NUMBER_OF_CALLS)
                .build();
    }

    /** Default {@link TimeLimiterConfig}: 10 s per-call timeout. */
    public static TimeLimiterConfig defaultTimeLimiterConfig() {
        return TimeLimiterConfig.custom().timeoutDuration(DEFAULT_TIMEOUT).build();
    }
}
