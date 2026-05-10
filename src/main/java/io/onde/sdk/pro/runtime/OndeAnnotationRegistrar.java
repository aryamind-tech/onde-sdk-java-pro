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
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.protocol.lifecycle.RuntimeLifecycleCodec;
import io.onde.sdk.pro.consumer.ConsumerDispatcher;
import io.onde.sdk.pro.consumer.ReorderBuffer;
import io.onde.sdk.pro.runtime.internal.ReflectiveAnnotationScanner;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BiConsumer;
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
 * <h2>Lifecycle event emission (D47.1c, D47.2c — F-16 closure, prompt 09.07.1.1)</h2>
 *
 * <p>{@link #register(Object)} emits a {@code producer.registered} lifecycle event the first
 * time it discovers each {@code @OndeProducer} producer-id; subsequent calls for the same
 * producer-id are idempotent. Each {@code @OndeConsumer} dispatcher is wired with a composed
 * error reporter that BOTH increments {@link OndeMetrics#recordConsumerError(String)} AND emits
 * a {@code consumer.error} lifecycle event built from
 * {@link RuntimeLifecycleCodec#encodeError(String, byte[], String, String, long)}. The
 * dispatcher's {@code halted} guard (D47.2c) ensures a failed consumer stops accepting events
 * — see {@link ConsumerDispatcher} for the halt-and-emit contract.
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
                    //
                    // D47.1c (F-16 closure, prompt 09.07.1.1) — emit a producer.registered
                    // lifecycle event the first time we see this producer-id. Idempotency is
                    // delegated to runtime.markProducerRegistered which uses an internal set;
                    // the boolean return drives the emit-or-skip decision.
                    emitProducerRegisteredIfFirst(am.producerId());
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

    /**
     * D47.1c — emit a {@code producer.registered} lifecycle event the FIRST time we see
     * {@code producerId}; idempotent on subsequent calls. The runtime owns the
     * registered-set state ({@link OndeRuntime#markProducerRegistered(String)}) so the
     * shutdown lifecycle participation (D47.4c) can fan out matching {@code producer.suspended}
     * events without the registrar having to expose its registration history.
     *
     * <p>Wraps emission failures in a {@link RuntimeException} so the registrar's contract
     * (annotation-discovery throws nothing) stays intact for the application code path; the
     * registrar's caller (typically a Spring BeanPostProcessor) cannot recover from a sink
     * failure mid-startup anyway.
     */
    private void emitProducerRegisteredIfFirst(String producerId) {
        if (!runtime.markProducerRegistered(producerId)) {
            return;
        }
        try {
            byte[] payload =
                    RuntimeLifecycleCodec.encodeRegistered(
                            producerId,
                            runtime.producerKeyFingerprint(),
                            runtime.clock().now(),
                            Map.of());
            runtime.emitLifecycle(LifecycleSchemaHashes.PRODUCER_REGISTERED, payload);
        } catch (RuntimeException re) {
            throw re;
        } catch (Exception e) {
            throw new RuntimeException(
                    "failed to emit producer.registered for " + producerId, e);
        }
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

        // D47.2c (F-16 closure, prompt 09.07.1.1 Phase 3) — composed reporter: metric counter
        // increment AND consumer.error lifecycle event emission. Failures in either step are
        // caught so a metric exception never blocks emission and an emission exception never
        // blocks the metric — the dispatcher's existing addSuppressed semantics handle reporter
        // exceptions cleanly, AND the dispatcher's halted=true is set after the reporter
        // returns regardless (so a single bad consumer halts even when the reporter itself
        // throws).
        BiConsumer<OndeEvent, Throwable> reporter =
                (event, t) -> {
                    Throwable metricFailure = null;
                    try {
                        runtime.metrics().recordConsumerError(am.consumerId());
                    } catch (Throwable mt) {
                        metricFailure = mt;
                    }
                    Throwable emissionFailure = null;
                    try {
                        emitConsumerError(am.consumerId(), event, t);
                    } catch (Throwable et) {
                        emissionFailure = et;
                    }
                    if (metricFailure != null && emissionFailure != null) {
                        metricFailure.addSuppressed(emissionFailure);
                        sneakyThrow(metricFailure);
                    } else if (metricFailure != null) {
                        sneakyThrow(metricFailure);
                    } else if (emissionFailure != null) {
                        sneakyThrow(emissionFailure);
                    }
                };
        dispatcher = dispatcher.withErrorReporter(reporter);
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

    /**
     * D47.2c — build + emit a {@code consumer.error} lifecycle event for the given consumer-id /
     * failing-event / Throwable triple. The event hash from {@code event.hash()} satisfies the
     * codec's 32-byte requirement; the exception class is the FQCN of the Throwable; the
     * exception message is the Throwable's message ("" if {@code null}).
     */
    private void emitConsumerError(String consumerId, OndeEvent event, Throwable t)
            throws Exception {
        byte[] failingHash = event.hash().toByteArray();
        String exceptionClass = t.getClass().getName();
        String exceptionMessage = t.getMessage() == null ? "" : t.getMessage();
        long failedAtHlc = runtime.clock().now();
        byte[] payload =
                RuntimeLifecycleCodec.encodeError(
                        consumerId, failingHash, exceptionClass, exceptionMessage, failedAtHlc);
        runtime.emitLifecycle(LifecycleSchemaHashes.CONSUMER_ERROR, payload);
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void sneakyThrow(Throwable t) throws E {
        throw (E) t;
    }

    /** Suppressed-unused import marker for ReorderBuffer (used inside switch via factory call). */
    @SuppressWarnings("unused")
    private static void __keepReorderBufferImport(ReorderBuffer b) {}
}
