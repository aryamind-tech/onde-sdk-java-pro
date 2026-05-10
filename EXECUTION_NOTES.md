# Execution Notes — onde-sdk-java-pro

Operator-facing notes that document deliberate deviations from upstream
prompts, captured at execution time so future readers see the reasoning
without re-deriving it from commit history.

---

## 09.07.3 — F-13 SDK-side resilience closure (D54.5 / D54.7, 2026-05-09)

The 09.07.3 prompt assumed an `OndeClient` gRPC client existed in this
repository whose calls would be wrapped with Resilience4j retry +
circuit-breaker + time-limiter (mirroring the 09.05 Witness-side
pattern). Phase 0 reconnaissance disproved that assumption.

### Reconnaissance findings (canonical at 2026-05-09)

- No `OndeClient.java` anywhere under `src/`.
- No `*Stub*.java` / `*GrpcClient*.java` anywhere under `src/`.
- Zero references to `io.grpc`, `ManagedChannel`, or any gRPC SDK in
  this module's main sources.
- The `pom.xml` itself stated (pre-09.07.3) that "retry policies, schema
  registry, observability, connection pool, health endpoints — are
  deferred to post-MVP when a paying customer drives the requirement."
- The SDK integrates with `onde-store` in-process via
  `io.onde.store.producer.ProducerContext` (the pro module's
  `EventProducer.wrap(...)` takes a `ProducerContext` instance and
  drives it directly; no remote call is involved).
- Chain heads persist via the embedded RocksDB
  `EmbeddedChainHeadStore`. Consumer checkpoints persist via the
  embedded `EmbeddedConsumerCheckpointer`.
- The only surface that even names "gRPC" is the `EventSink` SPI's
  Javadoc which lists "an Onde Store node via gRPC" as one of three
  possible destinations — but no concrete remote `EventSink` ships in
  v0.1.0.

### Closure decision

Per the prompt's "Critical honesty rule," option (b) was selected:
F-13 SDK-side **closes as a no-op** at the literal "wrap OndeClient
gRPC calls" level because there is no gRPC call site to wrap.
Architectural-level F-13 (Resilience4j integration across the codebase)
is **fully RESOLVED**: the Witness side received Resilience4j hardening
in 09.05; the SDK side has no transient-failure surface in v0.1.0
because the SDK does not perform network I/O.

### Forward-compatible kit shipped anyway

Rather than fabricate an `OndeClient`, this prompt shipped a small
forward-compatible kit under `io.onde.sdk.pro.resilience` that
customers can opt into when they wire a remote `EventSink` (gRPC, HTTP,
Kafka, …) in v0.1.x:

- `DefaultGrpcResilienceConfig` — Resilience4j defaults matching the
  original 09.05 § "SDK gRPC client" specification (3 attempts,
  exponential backoff 100 ms × 2.0; 50 % failure threshold, 80 %
  slow-call threshold (5 s slow-call duration), 30 s open-state, 20-call
  sliding window, 10 minimum calls; 10 s per-call timeout).
- `RetryableSinkClassifier` — gRPC + HTTP + IO retryability matrix per
  D54.8. Reflective gRPC + HTTP probes keep the classifier free of any
  client-library compile dependency. SDK conservative default: unknown
  exception classes do NOT retry (divergent from witness, justified by
  embedded SDK context where unknowns are more likely caller bugs than
  transients).
- `ResilientEventSink` — decorator that wraps any `EventSink` with
  Resilience4j retry + circuit-breaker + per-attempt timeout. Mirrors
  the witness-side `ResilientProofWriter` pattern (Resilience4j `Retry`
  + `Future.get(timeout)` for synchronous semantics, plus
  `CircuitBreaker` to fail fast on sustained failures). Builder lets
  customers override any of the three Resilience4j configs and supply
  an `OndeMetrics` sink + a logical sink id.

`OndeMetrics` (D47.6) gained three resilience methods + a `SinkStats`
record (D54.9): `recordSinkRetry(sinkId, success)`,
`recordSinkTimeout(sinkId)`,
`recordSinkCircuitBreakerTransition(sinkId, fromState, toState)`. The
Spring Boot starter's Micrometer wrapper will re-expose these as
`onde_sdk_grpc_retries_total{sink_id=…,outcome=…}` /
`onde_sdk_grpc_circuit_breaker_state{sink_id=…,state=…}` /
`onde_sdk_grpc_timeouts_total{sink_id=…}` — matching the original
prompt 09.05 metric-name surface.

### Spec impact

- `onde/docs/SPEC_DECISIONS.md` gains D54.7 (closure / no-op rationale +
  forward kit), D54.8 (SDK retryability matrix with conservative
  unknown-default), D54.9 (`OndeMetrics` resilience surface).
- Spec version stays at v3.1.2 — no version bump per the prompt's
  "no version bump required for D54.5 closure documentation"
  instruction.
- `onde-verify-python/findings.md` F-13 row updated from PARTIAL to
  RESOLVED with the no-op explanation cross-referenced.
