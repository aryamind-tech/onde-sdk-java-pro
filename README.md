# onde-sdk-java-pro

**Status:** placeholder — post-MVP.

Proprietary commercial extensions to the Apache 2.0 [`onde-sdk-java-core`](https://github.com/onde-io/onde-sdk-java).
This repository ships **only as a scaffold at MVP**; production-grade features are filled in
post-MVP when a paying customer drives the requirement. Do **not** publish this artifact to
Maven Central or any public distribution channel — see `LICENSE` for terms.

## What's in here today

The split done in prompt 07.06 carries over the production-grade SDK content that previously
lived in `onde-sdk-java`:

- `io.onde.sdk.pro.causal` — `CausalContext` (`ScopedValue`-backed `intended_after` propagation
  across virtual threads, T10 §7.3 / prompt 03.01)
- `io.onde.sdk.pro.compound` — `CompoundWriteBuilder` (encode side of T22 atomic multi-output;
  the read-side `CompoundEvent` decode lives in core)
- `io.onde.sdk.pro.consumer` — `ReorderBuffer` (TTL-bound, lifecycle-aware causal reorder buffer,
  I6) and `CausalTimeoutException`
- `io.onde.sdk.pro.lifecycle` — `LifecycleApi` / `LifecycleApiImpl` (T14, prompt 03.04)
- `io.onde.sdk.pro.producer` — `EventProducer` (fluent producer wrapping the BUSL
  `ProducerContext`, T33 + prompt 03.01)
- `io.onde.sdk.pro.aggregation` — `AggregationProducerProcessor` and friends (T11/T12 aggregation
  runtime, RocksDB-backed partial-state store)
- `io.onde.sdk.pro.runtime` — `OndeRuntime` + `ProducerInvoker` + `OndeMetrics` +
  `OndeAnnotationRegistrar` (D47, prompt 09.11). The annotation runtime that interprets
  `@OndeProducer` and wires `@OndeConsumer` methods into `ConsumerDispatcher`. Distinct
  from `AggregationProducerProcessor` — single-event-per-call vs join semantics.
- `io.onde.sdk.pro.persistence.internal` — `EmbeddedChainHeadStore` and
  `EmbeddedConsumerCheckpointer` (D47.3). RocksDB-backed implementations of the Apache 2.0
  interfaces in `onde-sdk-java-core`, for SDK-only deployments without Onde Store.

**Test count:** 96 tests (was 65 pre-09.11; +31 across persistence, runtime, scanner, and
the byte-identity test that proves the runtime is a thin wrapper over `HashComputer`).

## Annotation runtime quick start (D47, prompt 09.11)

```java
// 1. Build the runtime once, sharing it across the application.
OndeRuntime runtime = OndeRuntime.builder()
    .chainHeadStore(new EmbeddedChainHeadStore(dataDir.resolve("head")))
    .consumerCheckpointer(new EmbeddedConsumerCheckpointer(dataDir.resolve("cp")))
    .signer(new EventSigner(keyPair.getPrivate()))
    .producerKeyFingerprint(KeyFingerprint.fingerprint(keyPair.getPublic()))
    .clock(new HybridLogicalClock())
    .sink(event -> myStore.append(event))      // pluggable persistence
    .build();

// 2. Register annotated beans (in plain Java, or via Spring @Configuration).
OndeAnnotationRegistrar registrar = new OndeAnnotationRegistrar(runtime);
registrar.register(new PaymentProducer());
registrar.register(new OrderConsumer());

// 3. Producers invoke explicitly (v0.1.0); consumers receive via dispatcher.
runtime.invokeProducer("payments", 0, schemaHash, payloadBytes);
ConsumerDispatcher d = registrar.dispatcherFor("OrderConsumer.onOrder");
d.onEvent(receivedEvent);
```

For Spring Boot apps, add a `@Configuration` that exposes the `OndeRuntime` and
`OndeAnnotationRegistrar` beans and have the registrar walk
`ApplicationContext.getBeansOfType(Object.class)`. The full multi-module
`onde-sdk-java-pro-spring-boot-starter` (D47.4) is deferred to post-v0.1.0; for now the
helper above keeps the v0.1.0 surface free of Spring transitive dependencies.

## What's deferred to post-MVP

The prompt names the following Pro features as the eventual scope of this module; **none of them
are implemented today**. Each is filled in post-MVP when a paying customer drives the requirement:

- Retry policies with exponential backoff and idempotency tokens
- Schema registry client integration
- Migration helpers for schema evolution
- Observability hooks (Micrometer metrics, OpenTelemetry traces)
- Connection pool management for Onde Store gRPC clients
- Health check endpoints

## Layering with onde-sdk-java-core

Pro **composes with** the public `io.onde.sdk.EventSigner` (Apache 2.0, in
`onde-sdk-java-core` — moved out of BUSL by prompt 07.06.2 on 2026-05-08); it does not duplicate
the signing primitive. When the post-MVP advanced signers land in this repo, the layering is:

- `io.onde.sdk.EventSigner` (core) — single-shot ECDSA-P256 signature over a preimage.
- `io.onde.sdk.pro.*` (here) — operational sophistication: batching producers with backpressure,
  retry-aware signing clients, identity rotation across producer-key transfers, hardware key
  integration (PKCS#11, KMS, HSM), schema-registry-aware signing wrappers.

A pro signer that needs different cryptographic semantics (e.g. RFC 6979 deterministic ECDSA, or
a Schnorr variant) is the only legitimate reason to introduce a parallel signing implementation.
Even then, the canonical preimage definition stays in `onde-protocol` (`HashComputer.preimage`);
only the signature algorithm differs.

## Build

```
mvn clean verify
```

Requires JDK 21 and Maven 3.9+, plus a local install of the sibling Apache 2.0
modules (`onde-protocol`, `onde-sdk-java-core`, `onde-verify`) and the BUSL
`store-server` from `onde-store` — `EventProducer` wraps `ProducerContext` (D20
carry-over).

```
# from /home/othman/projects/, in dependency order:
( cd onde-protocol         && mvn -DskipTests install )
( cd onde-store/store-server && mvn -DskipTests install )
( cd onde-verify           && mvn -DskipTests install )
( cd onde-sdk-java         && mvn -DskipTests install )
( cd onde-sdk-java-pro     && mvn verify )
```

## Coordinates

```xml
<dependency>
    <groupId>io.onde</groupId>
    <artifactId>onde-sdk-java-pro</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

This artifact is **not** distributed via Maven Central. It ships through the private Aryamind
repository and is bundled with commercial Onde licenses.

## Relationship to onde-sdk-java-core

`onde-sdk-java-pro` extends `onde-sdk-java-core` — pro depends on core, core knows nothing about
pro. The split is documented in `../onde-sdk-java/SDK_SPLIT_DECISION.md`.
