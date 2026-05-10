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

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.timelimiter.TimeLimiterConfig;
import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.pro.runtime.EventSink;
import io.onde.sdk.pro.runtime.OndeMetrics;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link EventSink} decorator that wraps any concrete sink with Resilience4j retry +
 * circuit-breaker + per-attempt timeout (D54.5 / D54.7, prompt 09.07.3). Mirrors the witness-side
 * {@code io.onde.witness.core.resilience.ResilientProofWriter} pattern: Resilience4j {@link Retry}
 * provides backoff + classification; per-attempt timeout uses {@code Future.get(timeout)} on a
 * cached executor (kept synchronous to preserve {@link EventSink#accept(OndeEvent)}'s
 * blocking-IO contract); {@link CircuitBreaker} surrounds the timed call so sustained failures
 * fail fast rather than burning the retry budget.
 *
 * <h2>Honest scope (D54.7)</h2>
 *
 * <p>The SDK does not ship a gRPC client in v0.1.0. This decorator is dormant until a customer
 * wires a remote {@link EventSink} (e.g. their own gRPC, HTTP, or Kafka implementation) and wraps
 * it with {@link #builder(EventSink)}. The default in-process {@code EmbeddedChainHeadStore} +
 * direct {@code ProducerContext} path remains unchanged and incurs no resilience overhead.
 *
 * <h2>Threading + lifecycle</h2>
 *
 * <p>The per-attempt timeout uses a daemon-thread executor scoped to this decorator instance.
 * Customers MUST {@link #close()} the decorator at shutdown (or wire it under a try-with-resources
 * if their {@code EventSink} surface allows). Closing the decorator first closes the wrapped
 * delegate (delegating any closure semantics) and then shuts down the timeout executor.
 *
 * <h2>Metrics (D54.9)</h2>
 *
 * <p>When an {@link OndeMetrics} instance is supplied, the decorator records:
 *
 * <ul>
 *   <li>{@link OndeMetrics#recordSinkRetry(String, boolean)} — true after a successful eventual
 *       call that required at least one retry, false when the retry budget is exhausted.
 *   <li>{@link OndeMetrics#recordSinkTimeout(String)} — once per per-attempt timeout.
 *   <li>{@link OndeMetrics#recordSinkCircuitBreakerTransition(String, String, String)} — on every
 *       Resilience4j circuit-breaker state transition.
 * </ul>
 *
 * <p>Calls that succeed on the first try are NOT recorded as "successful retries" — only retries
 * that actually fired count.
 */
public final class ResilientEventSink implements EventSink, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ResilientEventSink.class);

    private final EventSink delegate;
    private final String sinkId;
    private final OndeMetrics metrics;
    private final Retry retry;
    private final CircuitBreaker circuitBreaker;
    private final long timeoutMillis;
    private final ExecutorService timeoutExecutor;

    private ResilientEventSink(Builder b) {
        this.delegate = Objects.requireNonNull(b.delegate, "delegate");
        this.sinkId = Objects.requireNonNullElse(b.sinkId, "default");
        this.metrics = b.metrics; // may be null — null-checks at record sites
        RetryConfig rc = b.retryConfig != null ? b.retryConfig
                : DefaultGrpcResilienceConfig.defaultRetryConfig();
        CircuitBreakerConfig cbc = b.circuitBreakerConfig != null ? b.circuitBreakerConfig
                : DefaultGrpcResilienceConfig.defaultCircuitBreakerConfig();
        TimeLimiterConfig tlc = b.timeLimiterConfig != null ? b.timeLimiterConfig
                : DefaultGrpcResilienceConfig.defaultTimeLimiterConfig();
        this.retry = Retry.of("onde-sdk-sink-" + sinkId, rc);
        this.circuitBreaker = CircuitBreaker.of("onde-sdk-sink-" + sinkId, cbc);
        this.timeoutMillis = tlc.getTimeoutDuration().toMillis();
        this.timeoutExecutor =
                Executors.newCachedThreadPool(
                        r -> {
                            Thread t = new Thread(r, "onde-sdk-sink-timeout-" + sinkId);
                            t.setDaemon(true);
                            return t;
                        });
        wireMetrics();
    }

    /** Convenience: wrap {@code delegate} with all-default resilience config and no metrics. */
    public static ResilientEventSink wrap(EventSink delegate) {
        return builder(delegate).build();
    }

    /** Builder seed. Customers can override any of the three Resilience4j configs. */
    public static Builder builder(EventSink delegate) {
        return new Builder(delegate);
    }

    @Override
    public void accept(OndeEvent event) throws Exception {
        Callable<Void> attempt =
                () -> {
                    runWithTimeout(() -> delegate.accept(event));
                    return null;
                };
        Callable<Void> circuited =
                CircuitBreaker.decorateCallable(circuitBreaker, attempt);
        Callable<Void> retried = Retry.decorateCallable(retry, circuited);
        try {
            retried.call();
        } catch (CallNotPermittedException cnp) {
            // Circuit breaker open — propagate without further wrapping so callers can detect.
            throw cnp;
        }
    }

    @Override
    public void close() throws Exception {
        try {
            if (delegate instanceof AutoCloseable closeable) {
                closeable.close();
            }
        } finally {
            timeoutExecutor.shutdownNow();
        }
    }

    /** Exposed for tests and operators that want to read circuit-breaker state directly. */
    public CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }

    /** Exposed for tests and operators that want to subscribe to retry events directly. */
    public Retry retry() {
        return retry;
    }

    private void runWithTimeout(SinkOperation op) throws Exception {
        Future<Void> future =
                timeoutExecutor.submit(
                        () -> {
                            op.run();
                            return null;
                        });
        try {
            future.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException te) {
            if (metrics != null) {
                metrics.recordSinkTimeout(sinkId);
            }
            future.cancel(true);
            throw new IOException(
                    "EventSink.accept timed out after " + timeoutMillis + " ms (sinkId=" + sinkId + ")",
                    te);
        } catch (ExecutionException ee) {
            // Unwrap so the retry classifier sees the real cause.
            Throwable cause = ee.getCause();
            if (cause instanceof Exception ex) {
                throw ex;
            }
            throw new IOException("EventSink.accept failed (sinkId=" + sinkId + ")", cause);
        }
    }

    private void wireMetrics() {
        retry.getEventPublisher()
                .onSuccess(
                        evt -> {
                            // onSuccess fires when the call eventually succeeded after at least
                            // one retry attempt. Calls that succeed on the first try go through
                            // onIgnoredError / no event at all.
                            if (metrics != null) {
                                metrics.recordSinkRetry(sinkId, true);
                            }
                            LOG.debug(
                                    "EventSink retry succeeded after {} attempts (sinkId={})",
                                    evt.getNumberOfRetryAttempts(),
                                    sinkId);
                        })
                .onError(
                        evt -> {
                            if (metrics != null) {
                                metrics.recordSinkRetry(sinkId, false);
                            }
                            LOG.warn(
                                    "EventSink retry exhausted after {} attempts (sinkId={}): {}",
                                    evt.getNumberOfRetryAttempts(),
                                    sinkId,
                                    evt.getLastThrowable() == null
                                            ? "<no cause>"
                                            : evt.getLastThrowable().toString());
                        });
        circuitBreaker
                .getEventPublisher()
                .onStateTransition(
                        evt -> {
                            String from = evt.getStateTransition().getFromState().name();
                            String to = evt.getStateTransition().getToState().name();
                            if (metrics != null) {
                                metrics.recordSinkCircuitBreakerTransition(sinkId, from, to);
                            }
                            LOG.info(
                                    "EventSink circuit breaker {} -> {} (sinkId={})",
                                    from,
                                    to,
                                    sinkId);
                        });
    }

    @FunctionalInterface
    private interface SinkOperation {
        void run() throws Exception;
    }

    /** Fluent builder. All Resilience4j configs default to {@link DefaultGrpcResilienceConfig}. */
    public static final class Builder {
        private final EventSink delegate;
        private String sinkId;
        private OndeMetrics metrics;
        private RetryConfig retryConfig;
        private CircuitBreakerConfig circuitBreakerConfig;
        private TimeLimiterConfig timeLimiterConfig;

        private Builder(EventSink delegate) {
            this.delegate = Objects.requireNonNull(delegate, "delegate");
        }

        /** Logical sink identifier (used for metric keying + thread names). Default: "default". */
        public Builder sinkId(String id) {
            this.sinkId = id;
            return this;
        }

        /** {@link OndeMetrics} sink for resilience counters (D54.9). Optional. */
        public Builder metrics(OndeMetrics metrics) {
            this.metrics = metrics;
            return this;
        }

        /** Override the default retry config. */
        public Builder retryConfig(RetryConfig config) {
            this.retryConfig = config;
            return this;
        }

        /** Override the default circuit-breaker config. */
        public Builder circuitBreakerConfig(CircuitBreakerConfig config) {
            this.circuitBreakerConfig = config;
            return this;
        }

        /** Override the default time-limiter config. */
        public Builder timeLimiterConfig(TimeLimiterConfig config) {
            this.timeLimiterConfig = config;
            return this;
        }

        public ResilientEventSink build() {
            return new ResilientEventSink(this);
        }
    }
}
