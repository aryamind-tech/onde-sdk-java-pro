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

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketException;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

class RetryableSinkClassifierTest {

    // ---------------------------------------------------------------------
    // IO + transient shapes
    // ---------------------------------------------------------------------

    @Test
    void timeoutExceptionIsRetryable() {
        assertThat(RetryableSinkClassifier.isRetryable(new TimeoutException("slow"))).isTrue();
    }

    @Test
    void interruptedIOExceptionIsRetryable() {
        assertThat(RetryableSinkClassifier.isRetryable(new InterruptedIOException()))
                .isTrue();
    }

    @Test
    void socketExceptionIsRetryable() {
        assertThat(RetryableSinkClassifier.isRetryable(new SocketException("conn reset")))
                .isTrue();
    }

    @Test
    void plainIOExceptionIsRetryable() {
        // Generic IOException without a status code — classified as transient (network glitch).
        assertThat(RetryableSinkClassifier.isRetryable(new IOException("boom"))).isTrue();
    }

    // ---------------------------------------------------------------------
    // Programmer-error / fatal shapes
    // ---------------------------------------------------------------------

    @Test
    void illegalArgumentIsFatal() {
        assertThat(RetryableSinkClassifier.isRetryable(new IllegalArgumentException("bad")))
                .isFalse();
    }

    @Test
    void nullPointerIsFatal() {
        assertThat(RetryableSinkClassifier.isRetryable(new NullPointerException("missing")))
                .isFalse();
    }

    // ---------------------------------------------------------------------
    // gRPC-shaped exceptions (reflective probe — no compile-time io.grpc dep)
    // ---------------------------------------------------------------------

    @Test
    void grpcUnavailableIsRetryable() {
        FakeGrpcException e = new FakeGrpcException(GrpcCode.UNAVAILABLE);
        assertThat(RetryableSinkClassifier.isRetryable(e)).isTrue();
    }

    @Test
    void grpcDeadlineExceededIsRetryable() {
        FakeGrpcException e = new FakeGrpcException(GrpcCode.DEADLINE_EXCEEDED);
        assertThat(RetryableSinkClassifier.isRetryable(e)).isTrue();
    }

    @Test
    void grpcResourceExhaustedIsRetryable() {
        FakeGrpcException e = new FakeGrpcException(GrpcCode.RESOURCE_EXHAUSTED);
        assertThat(RetryableSinkClassifier.isRetryable(e)).isTrue();
    }

    @Test
    void grpcInvalidArgumentIsFatal() {
        FakeGrpcException e = new FakeGrpcException(GrpcCode.INVALID_ARGUMENT);
        assertThat(RetryableSinkClassifier.isRetryable(e)).isFalse();
    }

    @Test
    void grpcPermissionDeniedIsFatal() {
        FakeGrpcException e = new FakeGrpcException(GrpcCode.PERMISSION_DENIED);
        assertThat(RetryableSinkClassifier.isRetryable(e)).isFalse();
    }

    @Test
    void grpcUnauthenticatedIsFatal() {
        FakeGrpcException e = new FakeGrpcException(GrpcCode.UNAUTHENTICATED);
        assertThat(RetryableSinkClassifier.isRetryable(e)).isFalse();
    }

    @Test
    void grpcNotFoundIsFatal() {
        FakeGrpcException e = new FakeGrpcException(GrpcCode.NOT_FOUND);
        assertThat(RetryableSinkClassifier.isRetryable(e)).isFalse();
    }

    @Test
    void grpcFailedPreconditionIsFatal() {
        FakeGrpcException e = new FakeGrpcException(GrpcCode.FAILED_PRECONDITION);
        assertThat(RetryableSinkClassifier.isRetryable(e)).isFalse();
    }

    @Test
    void grpcInternalIsNotRetryableByDefault() {
        // INTERNAL is neither in the retryable nor fatal set — SDK conservative default kicks in
        // (don't retry unknown). This differs from witness which would retry.
        FakeGrpcException e = new FakeGrpcException(GrpcCode.INTERNAL);
        assertThat(RetryableSinkClassifier.isRetryable(e)).isFalse();
    }

    // ---------------------------------------------------------------------
    // HTTP-shaped exceptions (statusCode())
    // ---------------------------------------------------------------------

    @Test
    void http429IsRetryable() {
        assertThat(RetryableSinkClassifier.isRetryable(new HttpException(429))).isTrue();
    }

    @Test
    void http503IsRetryable() {
        assertThat(RetryableSinkClassifier.isRetryable(new HttpException(503))).isTrue();
    }

    @Test
    void http400IsFatal() {
        assertThat(RetryableSinkClassifier.isRetryable(new HttpException(400))).isFalse();
    }

    @Test
    void http404IsFatal() {
        assertThat(RetryableSinkClassifier.isRetryable(new HttpException(404))).isFalse();
    }

    // ---------------------------------------------------------------------
    // Cause-chain unwrapping
    // ---------------------------------------------------------------------

    @Test
    void retryableCauseIsRetryable() {
        Throwable wrapped = new RuntimeException("outer", new SocketException("inner"));
        assertThat(RetryableSinkClassifier.isRetryable(wrapped)).isTrue();
    }

    @Test
    void fatalCauseShortCircuits() {
        // Even if a retryable shape is deeper in the chain, a fatal shape closer to the surface
        // wins.
        Throwable inner = new SocketException("transient inside");
        Throwable middle = new IllegalArgumentException("fatal middle", inner);
        Throwable outer = new RuntimeException("outer", middle);
        assertThat(RetryableSinkClassifier.isRetryable(outer)).isFalse();
    }

    @Test
    void unknownExceptionIsNotRetryable() {
        // SDK conservative default: unknown classes don't retry (D54.8).
        Throwable t = new RuntimeException("custom domain failure");
        assertThat(RetryableSinkClassifier.isRetryable(t)).isFalse();
    }

    @Test
    void nullThrowableIsNotRetryable() {
        assertThat(RetryableSinkClassifier.isRetryable(null)).isFalse();
    }

    // ---------------------------------------------------------------------
    // Helpers — fake gRPC + HTTP shapes for the reflective probes
    // ---------------------------------------------------------------------

    private enum GrpcCode {
        UNAVAILABLE,
        DEADLINE_EXCEEDED,
        RESOURCE_EXHAUSTED,
        INVALID_ARGUMENT,
        FAILED_PRECONDITION,
        PERMISSION_DENIED,
        UNAUTHENTICATED,
        NOT_FOUND,
        INTERNAL
    }

    private static final class FakeGrpcStatus {
        private final GrpcCode code;

        FakeGrpcStatus(GrpcCode code) {
            this.code = code;
        }

        public GrpcCode getCode() {
            return code;
        }
    }

    private static final class FakeGrpcException extends RuntimeException {
        private final FakeGrpcStatus status;

        FakeGrpcException(GrpcCode code) {
            super("fake grpc: " + code);
            this.status = new FakeGrpcStatus(code);
        }

        public FakeGrpcStatus getStatus() {
            return status;
        }
    }

    private static final class HttpException extends RuntimeException {
        private final int statusCode;

        HttpException(int statusCode) {
            super("http " + statusCode);
            this.statusCode = statusCode;
        }

        public Integer statusCode() {
            return statusCode;
        }
    }
}
