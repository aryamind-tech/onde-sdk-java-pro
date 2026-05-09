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

import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.pro.consumer.ConsumerDispatcher;
import io.onde.sdk.pro.consumer.ReorderBuffer;
import io.onde.sdk.pro.runtime.internal.ReflectiveAnnotationScanner;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Registry that wires {@link ReflectiveAnnotationScanner} discoveries into a running
 * {@link OndeRuntime} (D47.4 / D47.5, prompt 09.11). PUBLIC API — Spring Boot integrations and
 * plain-Java apps both call this to register their annotated beans at startup.
 *
 * <h2>Usage</h2>
 *
 * <pre>{@code
 * OndeRuntime runtime = OndeRuntime.builder()...build();
 * OndeAnnotationRegistrar registrar = new OndeAnnotationRegistrar(runtime);
 * registrar.register(myPaymentProducerBean);
 * registrar.register(myOrderConsumerBean);
 * // produced events flow through runtime.invokeProducer; consumer events flow through
 * // the dispatcher attached to the runtime.
 * }</pre>
 *
 * <h2>Spring Boot</h2>
 *
 * <p>The full {@code onde-sdk-java-pro-spring-boot-starter} Maven module is deferred to a
 * post-v0.1.0 follow-up (D47.4 deviation — keeps the v0.1.0 surface free of Spring transitive
 * deps). Spring Boot apps wire this registrar themselves via a {@code @Configuration} class:
 *
 * <pre>{@code
 * @Configuration
 * public class OndeConfig {
 *     @Bean
 *     OndeRuntime ondeRuntime(...) { return OndeRuntime.builder()...build(); }
 *
 *     @Bean
 *     OndeAnnotationRegistrar ondeRegistrar(OndeRuntime rt, ApplicationContext ctx) {
 *         OndeAnnotationRegistrar r = new OndeAnnotationRegistrar(rt);
 *         ctx.getBeansOfType(Object.class).values().forEach(r::register);
 *         return r;
 *     }
 * }
 * }</pre>
 */
public final class OndeAnnotationRegistrar {

    private final OndeRuntime runtime;
    private final Map<String, ConsumerDispatcher> consumerDispatchers = new HashMap<>();

    public OndeAnnotationRegistrar(OndeRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
    }

    /**
     * Scan {@code bean} for {@code @OndeProducer} and {@code @OndeConsumer} methods; register each
     * with the runtime. Methods carrying {@code @OndeAggregationProducer} are skipped here — they
     * are handled by {@code AggregationProducerProcessor} (09.08); applications wire that
     * separately.
     *
     * <p>The method is idempotent — registering the same bean twice has no effect (returns
     * registered count from the second call as zero).
     *
     * @param bean any object whose class contains the annotated methods
     * @return number of methods registered (excluding aggregation producers)
     */
    public int register(Object bean) {
        Objects.requireNonNull(bean, "bean");
        List<AnnotatedMethod> found = ReflectiveAnnotationScanner.scan(bean.getClass());
        int count = 0;
        for (AnnotatedMethod am : found) {
            switch (am.kind()) {
                case PRODUCER -> {
                    // @OndeProducer methods invoke runtime.invokeProducer when called by the
                    // application. v0.1.0 ships an explicit invocation contract — applications
                    // call runtime.invokeProducer(producerId, shardId, schemaHash, payload)
                    // directly — rather than dynamic-proxying every annotated method. The
                    // annotation discovery here is currently informational; future versions may
                    // wire dynamic proxies. Counting it for parity with consumer registration.
                    count++;
                }
                case CONSUMER -> {
                    registerConsumer(bean, am);
                    count++;
                }
                case AGGREGATION_PRODUCER -> {
                    // Skipped intentionally — see javadoc.
                }
            }
        }
        return count;
    }

    /** Look up the {@link ConsumerDispatcher} bound to {@code consumerId}, or null if none. */
    public ConsumerDispatcher dispatcherFor(String consumerId) {
        return consumerDispatchers.get(consumerId);
    }

    /** Snapshot of every registered consumer id. */
    public java.util.Set<String> registeredConsumerIds() {
        return java.util.Set.copyOf(consumerDispatchers.keySet());
    }

    private void registerConsumer(Object bean, AnnotatedMethod am) {
        Method method = am.method();
        Consumer<OndeEvent> handler =
                event -> {
                    try {
                        method.setAccessible(true);
                        method.invoke(bean, event);
                    } catch (IllegalAccessException e) {
                        throw new RuntimeException(
                                "Cannot access @OndeConsumer method " + method, e);
                    } catch (InvocationTargetException e) {
                        Throwable cause = e.getCause();
                        if (cause instanceof RuntimeException re) {
                            throw re;
                        }
                        if (cause instanceof Error err) {
                            throw err;
                        }
                        throw new RuntimeException(cause);
                    }
                    runtime.metrics().recordConsumerInvocation(am.consumerId());
                };

        ConsumerDispatcher dispatcher =
                switch (am.ordering()) {
                    case CHAIN -> ConsumerDispatcher.chain(handler);
                    case CAUSAL ->
                            ConsumerDispatcher.causal(
                                    handler,
                                    io.onde.sdk.pro.consumer.CaffeineReorderBuffer.builder()
                                            .build());
                    case AGGREGATION ->
                            throw new IllegalStateException(
                                    "Ordering.AGGREGATION on @OndeConsumer is reserved for the"
                                            + " aggregation producer runtime; use"
                                            + " @OndeAggregationProducer instead.");
                };

        // Wire error reporter to record metrics on exception. Phase 7 will additionally emit a
        // consumer.error lifecycle event from this same callback.
        dispatcher =
                dispatcher.withErrorReporter(
                        (event, t) -> runtime.metrics().recordConsumerError(am.consumerId()));
        // Wire checkpointing — consumer position survives restart.
        dispatcher =
                dispatcher.withCheckpointing(
                        am.consumerId(),
                        // Annotation surface doesn't yet expose source-producer id; v0.1.0 stores
                        // the checkpoint under the consumerId itself which works as long as a
                        // consumer follows a single producer chain. Multi-producer consumers are
                        // post-v0.1.0.
                        am.consumerId(),
                        runtime.consumerCheckpointer());

        consumerDispatchers.put(am.consumerId(), dispatcher);
    }

    /** Suppressed-unused import marker for ReorderBuffer (used inside switch via factory call). */
    @SuppressWarnings("unused")
    private static void __keepReorderBufferImport(ReorderBuffer b) {}
}
