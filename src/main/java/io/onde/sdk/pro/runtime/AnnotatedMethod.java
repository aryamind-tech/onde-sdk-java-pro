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

import io.onde.sdk.annotations.Ordering;
import java.lang.reflect.Method;
import java.util.Objects;

/**
 * Discovered annotated method (D47.5, prompt 09.11). A small immutable record produced by an
 * {@code AnnotationScanner} (reflective or compile-time generated). The runtime registers each
 * record with the appropriate processor — {@code @OndeProducer} → {@link OndeRuntime}; {@code
 * @OndeConsumer} → {@code ConsumerDispatcher}; {@code @OndeAggregationProducer} →
 * {@code AggregationProducerProcessor}.
 *
 * @param kind which annotation triggered the discovery
 * @param method the reflected method handle (always present, even when discovery used the
 *     compile-time manifest — the runtime resolves the manifest's class/method strings to a
 *     {@link Method} once at startup)
 * @param producerId producer chain id (for PRODUCER + AGGREGATION_PRODUCER kinds; null for
 *     CONSUMER)
 * @param consumerId consumer id (for CONSUMER kind; null otherwise)
 * @param ordering ordering mode (for CONSUMER kind; null otherwise)
 */
public record AnnotatedMethod(
        Kind kind,
        Method method,
        String producerId,
        String consumerId,
        Ordering ordering) {

    public enum Kind {
        PRODUCER,
        CONSUMER,
        AGGREGATION_PRODUCER
    }

    public AnnotatedMethod {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(method, "method");
        switch (kind) {
            case PRODUCER, AGGREGATION_PRODUCER -> {
                Objects.requireNonNull(producerId, "producerId");
                if (producerId.isEmpty()) {
                    throw new IllegalArgumentException("producerId must not be empty");
                }
            }
            case CONSUMER -> {
                Objects.requireNonNull(consumerId, "consumerId");
                Objects.requireNonNull(ordering, "ordering");
                if (consumerId.isEmpty()) {
                    throw new IllegalArgumentException("consumerId must not be empty");
                }
            }
        }
    }
}
