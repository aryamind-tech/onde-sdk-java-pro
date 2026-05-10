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
/**
 * Customer-opt-in resilience kit for the SDK's {@link io.onde.sdk.pro.runtime.EventSink} seam
 * (D54.5 / D54.7 / D54.8 / D54.9, prompt 09.07.3).
 *
 * <h2>Honest scope (D54.7)</h2>
 *
 * <p>The SDK does <strong>not</strong> ship a gRPC client in v0.1.0. There is no {@code
 * OndeClient}, no {@code ManagedChannel}, and no protobuf stub in either {@code onde-sdk-java} or
 * {@code onde-sdk-java-pro}. Integration with {@code onde-store} is in-process via {@link
 * io.onde.store.producer.ProducerContext}; chain heads persist through the embedded RocksDB {@link
 * io.onde.sdk.pro.persistence.internal.EmbeddedChainHeadStore}. F-13 (Resilience4j integration) is
 * therefore <strong>fully resolved</strong>: the witness side received Resilience4j hardening in
 * 09.05; the SDK side has no transient-failure surface in v0.1.0 because the SDK does not perform
 * network I/O.
 *
 * <p>This package ships a forward-compatible primitive for customers who later wire a remote
 * {@link io.onde.sdk.pro.runtime.EventSink} (gRPC, HTTP, Kafka, …). It is dormant until invoked;
 * the default in-process flow incurs no resilience overhead.
 *
 * <h2>Components</h2>
 *
 * <ul>
 *   <li>{@link io.onde.sdk.pro.resilience.DefaultGrpcResilienceConfig} — Resilience4j defaults
 *       matching the original prompt 09.05 § "SDK gRPC client" specification.
 *   <li>{@link io.onde.sdk.pro.resilience.RetryableSinkClassifier} — gRPC + HTTP + IO retryability
 *       matrix per D54.8 (conservative SDK default: don't retry unknown).
 *   <li>{@link io.onde.sdk.pro.resilience.ResilientEventSink} — decorator that wraps any {@link
 *       io.onde.sdk.pro.runtime.EventSink} with retry + circuit-breaker + per-attempt timeout,
 *       mirroring the witness-side {@code ResilientProofWriter} pattern.
 * </ul>
 *
 * <h2>Wiring example</h2>
 *
 * <pre>{@code
 * EventSink remote = new MyGrpcEventSink(channel);
 * EventSink hardened = ResilientEventSink.builder(remote)
 *         .sinkId("primary-store-grpc")
 *         .metrics(metrics)
 *         .build();   // applies DefaultGrpcResilienceConfig.* defaults
 * OndeRuntime runtime = OndeRuntime.newBuilder()
 *         .eventSink(hardened)
 *         .build();
 * }</pre>
 *
 * <p>Customers may override any of the three Resilience4j configs via
 * {@code .retryConfig(...)}, {@code .circuitBreakerConfig(...)}, {@code .timeLimiterConfig(...)}.
 */
package io.onde.sdk.pro.resilience;
