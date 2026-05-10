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

import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.timelimiter.TimeLimiterConfig;
import java.io.IOException;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * Locks the default Resilience4j config values to the prompt 09.05 § "SDK gRPC client"
 * specification (D54.5 / D54.7, prompt 09.07.3). Treat any failure here as a deliberate spec
 * change: bump the doc + the matching SPEC_DECISIONS entry alongside.
 */
class DefaultGrpcResilienceConfigTest {

    @Test
    void retryConfigDefaultsMatchSpec() {
        RetryConfig rc = DefaultGrpcResilienceConfig.defaultRetryConfig();
        assertThat(rc.getMaxAttempts()).isEqualTo(3);
        // Retryable predicate is the classifier.
        assertThat(rc.getExceptionPredicate().test(new IOException("x"))).isTrue();
        assertThat(rc.getExceptionPredicate().test(new IllegalArgumentException("x"))).isFalse();
    }

    @Test
    void circuitBreakerConfigDefaultsMatchSpec() {
        CircuitBreakerConfig cbc = DefaultGrpcResilienceConfig.defaultCircuitBreakerConfig();
        assertThat(cbc.getFailureRateThreshold()).isEqualTo(50.0f);
        assertThat(cbc.getSlowCallRateThreshold()).isEqualTo(80.0f);
        assertThat(cbc.getSlowCallDurationThreshold()).isEqualTo(Duration.ofSeconds(5));
        assertThat(cbc.getSlidingWindowSize()).isEqualTo(20);
        assertThat(cbc.getMinimumNumberOfCalls()).isEqualTo(10);
    }

    @Test
    void timeLimiterConfigDefaultsMatchSpec() {
        TimeLimiterConfig tlc = DefaultGrpcResilienceConfig.defaultTimeLimiterConfig();
        assertThat(tlc.getTimeoutDuration()).isEqualTo(Duration.ofSeconds(10));
    }
}
