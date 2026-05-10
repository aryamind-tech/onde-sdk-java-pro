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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.timelimiter.TimeLimiterConfig;
import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.pro.runtime.EventSink;
import io.onde.sdk.pro.runtime.OndeMetrics;
import java.io.IOException;
import java.net.SocketException;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * Tests for the customer-opt-in {@link ResilientEventSink} decorator (D54.5 / D54.7, prompt
 * 09.07.3). Mocks the wrapped {@link EventSink} via Mockito; {@link OndeEvent} arguments are also
 * mocked because the test does not exercise event payload semantics — only the decorator's retry
 * + circuit-breaker + timeout + metrics wiring.
 */
class ResilientEventSinkTest {

    // ---------------------------------------------------------------------
    // Retry behaviour
    // ---------------------------------------------------------------------

    @Test
    void retriesTransientFailures() throws Exception {
        EventSink mockSink = mock(EventSink.class);
        // Fail twice with retryable IO errors, then succeed.
        doThrow(new SocketException("transient 1"))
                .doThrow(new SocketException("transient 2"))
                .doNothing()
                .when(mockSink)
                .accept(any());

        try (ResilientEventSink resilient = ResilientEventSink.builder(mockSink)
                .sinkId("retry-test")
                .build()) {
            resilient.accept(mock(OndeEvent.class));
        }

        verify(mockSink, times(3)).accept(any());
    }

    @Test
    void exhaustsRetryBudgetAndRethrows() throws Exception {
        EventSink mockSink = mock(EventSink.class);
        doThrow(new SocketException("always down")).when(mockSink).accept(any());

        try (ResilientEventSink resilient = ResilientEventSink.builder(mockSink)
                .sinkId("exhaust-test")
                .build()) {
            assertThatThrownBy(() -> resilient.accept(mock(OndeEvent.class)))
                    .isInstanceOf(SocketException.class);
        }
        // Default 3 attempts.
        verify(mockSink, times(3)).accept(any());
    }

    @Test
    void doesNotRetryNonRetryable() throws Exception {
        EventSink mockSink = mock(EventSink.class);
        doThrow(new IllegalArgumentException("bad input")).when(mockSink).accept(any());

        try (ResilientEventSink resilient = ResilientEventSink.builder(mockSink)
                .sinkId("non-retryable-test")
                .build()) {
            assertThatThrownBy(() -> resilient.accept(mock(OndeEvent.class)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        // Fatal classification → exactly one call, no retry.
        verify(mockSink, times(1)).accept(any());
    }

    @Test
    void doesNotRetryUnknownException() throws Exception {
        // SDK conservative default (D54.8): unknown exception classes are not retried.
        EventSink mockSink = mock(EventSink.class);
        doThrow(new RuntimeException("custom unknown failure")).when(mockSink).accept(any());

        try (ResilientEventSink resilient = ResilientEventSink.builder(mockSink)
                .sinkId("unknown-test")
                .build()) {
            assertThatThrownBy(() -> resilient.accept(mock(OndeEvent.class)))
                    .isInstanceOf(RuntimeException.class);
        }
        verify(mockSink, times(1)).accept(any());
    }

    // ---------------------------------------------------------------------
    // Customer config override
    // ---------------------------------------------------------------------

    @Test
    void respectsCustomRetryConfig() throws Exception {
        RetryConfig custom = RetryConfig.custom()
                .maxAttempts(5)
                .retryOnException(RetryableSinkClassifier::isRetryable)
                .build();

        EventSink mockSink = mock(EventSink.class);
        doThrow(new SocketException("always")).when(mockSink).accept(any());

        try (ResilientEventSink resilient = ResilientEventSink.builder(mockSink)
                .sinkId("custom-retry-test")
                .retryConfig(custom)
                .build()) {
            assertThatThrownBy(() -> resilient.accept(mock(OndeEvent.class)))
                    .isInstanceOf(SocketException.class);
        }
        verify(mockSink, times(5)).accept(any());
    }

    @Test
    void respectsCustomCircuitBreakerConfig() throws Exception {
        // Tiny window (5 calls, all required) so the breaker opens deterministically.
        CircuitBreakerConfig customCb = CircuitBreakerConfig.custom()
                .slidingWindowSize(5)
                .minimumNumberOfCalls(5)
                .failureRateThreshold(50.0f)
                .waitDurationInOpenState(Duration.ofSeconds(60))
                .build();
        // Disable retry so each .accept() corresponds to exactly one circuit-breaker observation.
        RetryConfig noRetry = RetryConfig.custom().maxAttempts(1).build();

        EventSink mockSink = mock(EventSink.class);
        doThrow(new SocketException("down")).when(mockSink).accept(any());

        try (ResilientEventSink resilient = ResilientEventSink.builder(mockSink)
                .sinkId("custom-cb-test")
                .retryConfig(noRetry)
                .circuitBreakerConfig(customCb)
                .build()) {
            // Trigger five failures to fill the window.
            for (int i = 0; i < 5; i++) {
                try {
                    resilient.accept(mock(OndeEvent.class));
                } catch (Exception expected) {
                    // expected
                }
            }
            assertThat(resilient.circuitBreaker().getState()).isEqualTo(CircuitBreaker.State.OPEN);

            // Subsequent call short-circuits before reaching the delegate.
            assertThatThrownBy(() -> resilient.accept(mock(OndeEvent.class)))
                    .isInstanceOf(CallNotPermittedException.class);
        }
        // Five attempts hit the delegate; the sixth was blocked by the breaker.
        verify(mockSink, times(5)).accept(any());
    }

    // ---------------------------------------------------------------------
    // Timeout behaviour
    // ---------------------------------------------------------------------

    @Test
    void timesOutSlowCalls() throws Exception {
        TimeLimiterConfig fastTimeout = TimeLimiterConfig.custom()
                .timeoutDuration(Duration.ofMillis(100))
                .build();
        // Disable retry so the test does not amplify the slow path.
        RetryConfig noRetry = RetryConfig.custom().maxAttempts(1).build();

        EventSink slowSink = mock(EventSink.class);
        doAnswer(inv -> {
                    Thread.sleep(2000);
                    return null;
                })
                .when(slowSink)
                .accept(any());

        OndeMetrics metrics = new OndeMetrics();
        try (ResilientEventSink resilient = ResilientEventSink.builder(slowSink)
                .sinkId("timeout-test")
                .retryConfig(noRetry)
                .timeLimiterConfig(fastTimeout)
                .metrics(metrics)
                .build()) {
            assertThatThrownBy(() -> resilient.accept(mock(OndeEvent.class)))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("timed out");
        }
        assertThat(metrics.snapshotSink("timeout-test").timeouts()).isEqualTo(1);
    }

    // ---------------------------------------------------------------------
    // Metrics integration
    // ---------------------------------------------------------------------

    @Test
    void recordsRetrySuccessOnEventualSuccess() throws Exception {
        EventSink mockSink = mock(EventSink.class);
        doThrow(new SocketException("once"))
                .doNothing()
                .when(mockSink)
                .accept(any());

        OndeMetrics metrics = new OndeMetrics();
        try (ResilientEventSink resilient = ResilientEventSink.builder(mockSink)
                .sinkId("metrics-success-test")
                .metrics(metrics)
                .build()) {
            resilient.accept(mock(OndeEvent.class));
        }

        OndeMetrics.SinkStats stats = metrics.snapshotSink("metrics-success-test");
        assertThat(stats.retrySuccesses()).isEqualTo(1);
        assertThat(stats.retryFailures()).isZero();
    }

    @Test
    void recordsRetryFailureOnExhaustion() throws Exception {
        EventSink mockSink = mock(EventSink.class);
        doThrow(new SocketException("always")).when(mockSink).accept(any());

        OndeMetrics metrics = new OndeMetrics();
        try (ResilientEventSink resilient = ResilientEventSink.builder(mockSink)
                .sinkId("metrics-failure-test")
                .metrics(metrics)
                .build()) {
            assertThatThrownBy(() -> resilient.accept(mock(OndeEvent.class)))
                    .isInstanceOf(SocketException.class);
        }

        OndeMetrics.SinkStats stats = metrics.snapshotSink("metrics-failure-test");
        assertThat(stats.retryFailures()).isEqualTo(1);
        assertThat(stats.retrySuccesses()).isZero();
    }

    @Test
    void recordsCircuitBreakerStateTransitions() throws Exception {
        CircuitBreakerConfig customCb = CircuitBreakerConfig.custom()
                .slidingWindowSize(5)
                .minimumNumberOfCalls(5)
                .failureRateThreshold(50.0f)
                .waitDurationInOpenState(Duration.ofSeconds(60))
                .build();
        RetryConfig noRetry = RetryConfig.custom().maxAttempts(1).build();

        EventSink mockSink = mock(EventSink.class);
        doThrow(new SocketException("down")).when(mockSink).accept(any());

        OndeMetrics metrics = new OndeMetrics();
        try (ResilientEventSink resilient = ResilientEventSink.builder(mockSink)
                .sinkId("metrics-cb-test")
                .retryConfig(noRetry)
                .circuitBreakerConfig(customCb)
                .metrics(metrics)
                .build()) {
            for (int i = 0; i < 5; i++) {
                try {
                    resilient.accept(mock(OndeEvent.class));
                } catch (Exception expected) {
                    // expected
                }
            }
            // Breaker has transitioned CLOSED → OPEN.
            assertThat(metrics.snapshotSink("metrics-cb-test").circuitState()).isEqualTo("OPEN");
        }
    }

    @Test
    void firstTrySuccessIsNotRecordedAsRetry() throws Exception {
        EventSink mockSink = mock(EventSink.class);
        doNothing().when(mockSink).accept(any());

        OndeMetrics metrics = new OndeMetrics();
        try (ResilientEventSink resilient = ResilientEventSink.builder(mockSink)
                .sinkId("first-try-test")
                .metrics(metrics)
                .build()) {
            resilient.accept(mock(OndeEvent.class));
        }

        OndeMetrics.SinkStats stats = metrics.snapshotSink("first-try-test");
        assertThat(stats.retrySuccesses()).isZero();
        assertThat(stats.retryFailures()).isZero();
        verify(mockSink, atLeastOnce()).accept(any());
    }

    // ---------------------------------------------------------------------
    // Lifecycle
    // ---------------------------------------------------------------------

    @Test
    void closeDelegatesToCloseableSink() throws Exception {
        CloseableSink closeable = new CloseableSink();
        ResilientEventSink resilient = ResilientEventSink.builder(closeable)
                .sinkId("close-test")
                .build();
        resilient.close();
        assertThat(closeable.closed).isTrue();
    }

    @Test
    void closeOnNonCloseableSinkIsSafe() throws Exception {
        EventSink mockSink = mock(EventSink.class);
        ResilientEventSink resilient = ResilientEventSink.builder(mockSink)
                .sinkId("close-non-closeable")
                .build();
        resilient.close(); // should not throw
    }

    private static final class CloseableSink implements EventSink, AutoCloseable {
        boolean closed;

        @Override
        public void accept(OndeEvent event) {
            // no-op
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
