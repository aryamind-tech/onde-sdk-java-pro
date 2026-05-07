/**
 * Aggregation Producer runtime (T11/T12). Bridges the {@code @OndeAggregationProducer} declaration
 * to the producer write path: durable per-window join state in {@link
 * io.onde.sdk.pro.aggregation.PartialAggregationStore}, automatic idempotency-token derivation, and
 * automatic {@code intendedAfter} population on the output event.
 */
package io.onde.sdk.pro.aggregation;
