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
package io.onde.sdk.pro.runtime.internal;

import io.onde.sdk.annotations.OndeAggregationProducer;
import io.onde.sdk.annotations.OndeConsumer;
import io.onde.sdk.annotations.OndeProducer;
import io.onde.sdk.pro.runtime.AnnotatedMethod;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * Runtime-reflection-based annotation scanner (D47.5, prompt 09.11). Walks the supplied
 * {@code Class<?>} (typically a Spring component or a plain @{@code @OndeProducer}-annotated bean)
 * and returns every annotated method as an {@link AnnotatedMethod} record.
 *
 * <h2>Naming conventions for v0.1.0</h2>
 *
 * <p>The annotation surface is intentionally sparse — neither {@code @OndeProducer} nor
 * {@code @OndeAggregationProducer} carries a {@code producerId} attribute. v0.1.0 derives the id
 * from the declaring class:
 *
 * <ul>
 *   <li>{@code producerId} = lowercase simple class name (e.g. {@code PaymentProducer} →
 *       {@code paymentproducer}).
 *   <li>{@code consumerId} = simple class name + "." + method name (e.g.
 *       {@code OrderConsumer.onOrder} → {@code OrderConsumer.onOrder}).
 * </ul>
 *
 * <p>Applications wanting custom ids should either rename their classes or supply explicit ids via
 * future annotation attributes (post-v0.1.0). The Spring Boot starter (Phase 6) will expose the
 * naming function as a configurable bean.
 */
public final class ReflectiveAnnotationScanner {

    private ReflectiveAnnotationScanner() {}

    /** Scan a single class and return all annotated methods. */
    public static List<AnnotatedMethod> scan(Class<?> clazz) {
        Objects.requireNonNull(clazz, "clazz");
        List<AnnotatedMethod> out = new ArrayList<>();
        for (Method m : clazz.getDeclaredMethods()) {
            AnnotatedMethod annotated = inspect(m);
            if (annotated != null) {
                out.add(annotated);
            }
        }
        return out;
    }

    /** Scan a collection of classes (e.g. Spring's bean definition list). */
    public static List<AnnotatedMethod> scanAll(Iterable<Class<?>> classes) {
        Objects.requireNonNull(classes, "classes");
        List<AnnotatedMethod> out = new ArrayList<>();
        for (Class<?> c : classes) {
            out.addAll(scan(c));
        }
        return out;
    }

    private static AnnotatedMethod inspect(Method m) {
        OndeProducer producer = m.getAnnotation(OndeProducer.class);
        OndeConsumer consumer = m.getAnnotation(OndeConsumer.class);
        OndeAggregationProducer aggregation = m.getAnnotation(OndeAggregationProducer.class);

        // Mutually exclusive: a single method should carry at most one of these.
        int annotationCount =
                (producer != null ? 1 : 0)
                        + (consumer != null ? 1 : 0)
                        + (aggregation != null ? 1 : 0);
        if (annotationCount == 0) {
            return null;
        }
        if (annotationCount > 1) {
            throw new IllegalStateException(
                    "Method "
                            + m
                            + " carries more than one of @OndeProducer / @OndeConsumer /"
                            + " @OndeAggregationProducer — annotations are mutually exclusive.");
        }

        if (producer != null) {
            // D49.7 — read multi-party attributes off the annotation.
            String[] coSigners = producer.coSigners();
            String[] thresholdSigners = producer.thresholdSigners();
            int thresholdRequired = producer.thresholdRequired();
            if (coSigners.length > 0 && thresholdSigners.length > 0) {
                throw new IllegalStateException(
                        "Method "
                                + m
                                + " has both @OndeProducer.coSigners and"
                                + " @OndeProducer.thresholdSigners — these are mutually"
                                + " exclusive (D49.7).");
            }
            java.util.List<String> aliases;
            if (coSigners.length > 0) {
                aliases = java.util.List.of(coSigners);
            } else if (thresholdSigners.length > 0) {
                aliases = java.util.List.of(thresholdSigners);
                if (thresholdRequired < 1
                        || thresholdRequired > 1 + thresholdSigners.length) {
                    throw new IllegalStateException(
                            "Method "
                                    + m
                                    + " @OndeProducer.thresholdRequired must be in [1, "
                                    + (1 + thresholdSigners.length)
                                    + "]; got "
                                    + thresholdRequired);
                }
            } else {
                aliases = java.util.List.of();
                thresholdRequired = 0;
            }
            return new AnnotatedMethod(
                    AnnotatedMethod.Kind.PRODUCER,
                    m,
                    derivedProducerId(m.getDeclaringClass()),
                    null,
                    null,
                    aliases,
                    coSigners.length > 0 ? 0 : thresholdRequired);
        }
        if (aggregation != null) {
            return new AnnotatedMethod(
                    AnnotatedMethod.Kind.AGGREGATION_PRODUCER,
                    m,
                    derivedProducerId(m.getDeclaringClass()),
                    null,
                    null);
        }
        // CONSUMER
        return new AnnotatedMethod(
                AnnotatedMethod.Kind.CONSUMER,
                m,
                null,
                derivedConsumerId(m),
                consumer.ordering());
    }

    /** v0.1.0 default: lowercase simple class name. */
    public static String derivedProducerId(Class<?> clazz) {
        return clazz.getSimpleName().toLowerCase(Locale.ROOT);
    }

    /** v0.1.0 default: {@code SimpleClassName.methodName}. */
    public static String derivedConsumerId(Method m) {
        return m.getDeclaringClass().getSimpleName() + "." + m.getName();
    }
}
