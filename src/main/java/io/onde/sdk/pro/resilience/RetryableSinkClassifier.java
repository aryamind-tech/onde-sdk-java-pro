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

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketException;
import java.nio.channels.ClosedChannelException;
import java.util.concurrent.TimeoutException;

/**
 * Classifies exceptions raised by a remote {@link io.onde.sdk.pro.runtime.EventSink} into
 * <em>retryable</em> and <em>fatal</em> buckets (D54.5 / D54.8, prompt 09.07.3).
 *
 * <h2>Retryable bucket</h2>
 *
 * <ul>
 *   <li>{@link TimeoutException}, {@link InterruptedIOException}, {@link SocketException}, {@link
 *       ClosedChannelException} — transient I/O failures.
 *   <li>Any class whose simple name ends with {@code RetryableException} (covers AWS / GCP SDK
 *       conventions reflectively without compile-time dependencies).
 *   <li>gRPC {@code StatusRuntimeException} / {@code StatusException} with a {@code Code} of {@code
 *       UNAVAILABLE}, {@code DEADLINE_EXCEEDED}, or {@code RESOURCE_EXHAUSTED}. Detected
 *       reflectively (no compile-time dependency on {@code io.grpc}); the heuristic walks the cause
 *       chain looking for a {@code getStatus().getCode().name()} string in the retryable set.
 *   <li>Exceptions exposing a {@code statusCode()} method that returns 429 or any 5xx (HTTP / REST
 *       seam compatibility).
 * </ul>
 *
 * <h2>Fatal bucket</h2>
 *
 * <ul>
 *   <li>{@link IllegalArgumentException}, {@link NullPointerException} — programmer errors.
 *   <li>gRPC codes {@code INVALID_ARGUMENT}, {@code FAILED_PRECONDITION}, {@code PERMISSION_DENIED},
 *       {@code UNAUTHENTICATED}, {@code NOT_FOUND}, {@code ALREADY_EXISTS}, {@code OUT_OF_RANGE}.
 *       Retrying these amplifies bad input.
 *   <li>HTTP 4xx (other than 429).
 * </ul>
 *
 * <h2>Conservative default for unknown exception classes</h2>
 *
 * <p>This SDK classifier returns <strong>{@code false} (not retryable)</strong> for any exception
 * class it cannot positively identify as transient. This <strong>diverges</strong> from the
 * Witness-side {@code io.onde.witness.core.resilience.RetryableClassifier}, which retries unknown
 * exceptions on the assumption that an adapter producing unrecognised errors is more likely flaky
 * than fundamentally broken (09.05 D54.4).
 *
 * <p>The SDK divergence is <strong>intentional</strong>. SDK consumers are customer application
 * code that typically wraps remote sinks where a non-retryable error class — for example, a
 * serialisation mismatch, a permission denial, or a contract violation — should fail fast rather
 * than trigger retry storms that hide the underlying issue. An embedded SDK that silently retries
 * on unrecognised exceptions amplifies caller bugs across the network without aiding recovery.
 *
 * <p>If a customer reports a retry behaviour that surprises them, the most likely diagnosis is a
 * sink throwing a custom exception class that the classifier doesn't recognise. The classifier's
 * conservative default surfaces the issue immediately rather than masking it with retries.
 *
 * <p>Customers who want retry-on-unknown semantics for their specific sink implementation can
 * supply their own predicate to {@link io.onde.sdk.pro.resilience.ResilientEventSink} via the
 * builder's classifier override, rather than depending on this default.
 */
public final class RetryableSinkClassifier {

    private RetryableSinkClassifier() {}

    /** True iff {@code throwable} (or anything in its cause chain) is plausibly retryable. */
    public static boolean isRetryable(Throwable throwable) {
        if (throwable == null) {
            return false;
        }
        Throwable cursor = throwable;
        for (int i = 0; i < 16 && cursor != null; i++) {
            if (isFatalShape(cursor)) {
                return false;
            }
            if (isRetryableShape(cursor)) {
                return true;
            }
            cursor = cursor.getCause() == cursor ? null : cursor.getCause();
        }
        // SDK-side conservative default: do NOT retry unknown exception classes.
        // Embedded SDK context — unknown failures are more likely caller bugs than transients.
        return false;
    }

    private static boolean isRetryableShape(Throwable t) {
        if (t instanceof TimeoutException
                || t instanceof InterruptedIOException
                || t instanceof SocketException
                || t instanceof ClosedChannelException) {
            return true;
        }
        String cls = t.getClass().getName();
        if (cls.endsWith("RetryableException")) {
            return true;
        }
        String grpcCode = readGrpcCode(t);
        if (grpcCode != null) {
            return switch (grpcCode) {
                case "UNAVAILABLE", "DEADLINE_EXCEEDED", "RESOURCE_EXHAUSTED" -> true;
                default -> false;
            };
        }
        Integer status = readStatusCode(t);
        if (status != null) {
            return status == 429 || (status >= 500 && status <= 599);
        }
        // Generic IOException without status — possibly transient (network glitch). Retry.
        return t instanceof IOException;
    }

    private static boolean isFatalShape(Throwable t) {
        if (t instanceof IllegalArgumentException || t instanceof NullPointerException) {
            return true;
        }
        String grpcCode = readGrpcCode(t);
        if (grpcCode != null) {
            return switch (grpcCode) {
                case "INVALID_ARGUMENT",
                        "FAILED_PRECONDITION",
                        "PERMISSION_DENIED",
                        "UNAUTHENTICATED",
                        "NOT_FOUND",
                        "ALREADY_EXISTS",
                        "OUT_OF_RANGE" -> true;
                default -> false;
            };
        }
        Integer status = readStatusCode(t);
        if (status != null) {
            return status >= 400 && status < 500 && status != 429;
        }
        return false;
    }

    /**
     * Reflectively read a gRPC {@code Status.Code} name from {@code t} (typically a {@code
     * io.grpc.StatusRuntimeException}). Returns {@code null} if the throwable does not expose a
     * gRPC-shaped {@code getStatus().getCode().name()} chain.
     */
    private static String readGrpcCode(Throwable t) {
        try {
            var statusM = t.getClass().getMethod("getStatus");
            Object status = statusM.invoke(t);
            if (status == null) {
                return null;
            }
            var codeM = status.getClass().getMethod("getCode");
            Object code = codeM.invoke(status);
            if (code == null) {
                return null;
            }
            return ((Enum<?>) code).name();
        } catch (ReflectiveOperationException | ClassCastException ignored) {
            return null;
        }
    }

    /**
     * Reflectively read an HTTP {@code statusCode()} from {@code t} (AWS / generic HTTP SDK shape).
     * Returns {@code null} if the throwable does not expose a {@code statusCode()} method.
     */
    private static Integer readStatusCode(Throwable t) {
        try {
            var m = t.getClass().getMethod("statusCode");
            Object v = m.invoke(t);
            if (v instanceof Integer i) {
                return i;
            }
        } catch (ReflectiveOperationException ignored) {
            // No statusCode() — fall through.
        }
        return null;
    }
}
