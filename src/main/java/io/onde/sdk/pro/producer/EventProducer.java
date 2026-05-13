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
package io.onde.sdk.pro.producer;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.producer.WriteResult;
import io.onde.sdk.pro.causal.CausalContext;
import io.onde.sdk.pro.lifecycle.LifecycleApi;
import io.onde.sdk.pro.lifecycle.LifecycleApiImpl;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * User-facing fluent producer (prompt 03.01). Wraps {@link ProducerContext} so applications never
 * construct events directly; they describe the write through a chained builder and the SDK handles
 * preimage construction, signing, dedup, fsync policy, and CAS commit.
 *
 * <p>The class is named {@code EventProducer} to disambiguate from the {@code @OndeProducer}
 * annotation in {@code io.onde.sdk.annotations}, which marks user methods as event sources at the
 * framework-integration layer (T33). The two have orthogonal roles: the annotation is a
 * declaration, this class is the runtime that performs the write.
 *
 * <h2>Usage</h2>
 *
 * <pre>{@code
 * EventProducer producer = EventProducer.wrap(producerContext);
 *
 * // explicit predecessors
 * OndeEvent e1 = producer.write()
 *         .payload(bytes)
 *         .intendedAfter(prior1, prior2)
 *         .send();
 *
 * // automatic propagation from the consumer that is currently delivering
 * // an event to this thread (or aggregation context)
 * OndeEvent e2 = producer.write()
 *         .payload(bytes)
 *         .send();   // intendedAfter taken from CausalContext.currentCausalHashes()
 * }</pre>
 *
 * <h2>Threading</h2>
 *
 * <p>{@code EventProducer} inherits {@link ProducerContext}'s single-writer contract: at most one
 * thread at a time may invoke {@link WriteRequestBuilder#send()} for a given producer. This matches
 * the canonical hash chain semantic — interleaving two writers would race on the head pointer and
 * produce orphan records.
 */
public final class EventProducer {

    private final ProducerContext context;
    private final ProducerContext lifecycleContext;

    private EventProducer(ProducerContext context, ProducerContext lifecycleContext) {
        this.context = context;
        this.lifecycleContext = lifecycleContext;
    }

    /**
     * Wrap a {@link ProducerContext} so its writes go through the fluent SDK builder. {@link
     * #lifecycle()} will throw on this instance — to enable the lifecycle API, use {@link
     * #wrap(ProducerContext, ProducerContext)} with both the data and the lifecycle chain {@code
     * ProducerContext}s.
     */
    public static EventProducer wrap(ProducerContext context) {
        Objects.requireNonNull(context, "context");
        return new EventProducer(context, null);
    }

    /**
     * Wrap a producer that has both a data chain and a separate lifecycle chain (T14, prompt
     * 03.04). The {@code lifecycleContext}'s producerId must be the {@link
     * io.onde.protocol.lifecycle.LifecycleProducerId#forProducer lifecycle/} sibling of the data
     * context's producerId — enforced at construction so a lifecycle event never lands on a data
     * chain by mistake.
     */
    public static EventProducer wrap(ProducerContext context, ProducerContext lifecycleContext) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(lifecycleContext, "lifecycleContext");
        String expected =
                io.onde.protocol.lifecycle.LifecycleProducerId.forProducer(context.producerId());
        if (!expected.equals(lifecycleContext.producerId())) {
            throw new IllegalArgumentException(
                    "lifecycleContext producerId must be '"
                            + expected
                            + "' but is '"
                            + lifecycleContext.producerId()
                            + "'");
        }
        return new EventProducer(context, lifecycleContext);
    }

    /** The wrapped {@link ProducerContext} — exposed for callers that need lower-level access. */
    public ProducerContext context() {
        return context;
    }

    /**
     * The lifecycle API for this producer, or throws if no lifecycle chain was wired at
     * construction time. Lifecycle events are written to a separate {@code lifecycle/X} chain (T14
     * §23.1) so consumers can subscribe to lifecycle transitions without scanning every data event.
     */
    public LifecycleApi lifecycle() {
        if (lifecycleContext == null) {
            throw new IllegalStateException(
                    "no lifecycle chain wired — use EventProducer.wrap(data, lifecycle) to enable"
                            + " the lifecycle API");
        }
        return new LifecycleApiImpl(lifecycleContext, context);
    }

    /** Begin a new write. Configure the builder, then call {@link WriteRequestBuilder#send()}. */
    public WriteRequestBuilder write() {
        return new WriteRequestBuilder(this);
    }

    /**
     * Begin a new compound write (T22, prompt 03.05). The returned builder accumulates sub-events;
     * {@code .send()} encodes them as one CompoundPayload and commits a single chain entry — atomic
     * via the standard CAS path. Consumers see one {@link io.onde.protocol.event.OndeEvent} whose
     * payload decodes back to a {@link io.onde.sdk.compound.CompoundEvent}.
     */
    public io.onde.sdk.pro.compound.CompoundWriteBuilder writeCompound() {
        return new io.onde.sdk.pro.compound.CompoundWriteBuilder(this);
    }

    /**
     * Fluent builder. Mutations return {@code this} so calls chain. The builder itself is not
     * thread-safe — construct one per write. {@link #send()} commits the event.
     */
    public static final class WriteRequestBuilder {

        private final EventProducer producer;
        private byte[] payload;
        private io.onde.protocol.content.ContentRef contentRef;
        private byte[] idempotencyToken;
        private List<EventHash> intendedAfter;
        private boolean intendedAfterExplicit;
        private String eventType = "";

        private WriteRequestBuilder(EventProducer producer) {
            this.producer = producer;
        }

        /**
         * Tag this write with an out-of-envelope domain identifier (e.g. {@code
         * "payment.processed"}) that the F-STORE-QUERY-1 query index uses to support {@code
         * QueryByEventType}. Empty string (the default) preserves byte-identical behaviour with
         * the no-eventType code path.
         *
         * <p>Recommended convention: lowercase dotted-segment identifiers, e.g. {@code
         * "domain.action"}; the SDK does not enforce a format because the index treats the
         * string as opaque UTF-8 bytes.
         */
        public WriteRequestBuilder eventType(String eventType) {
            this.eventType = Objects.requireNonNull(eventType, "eventType");
            return this;
        }

        /**
         * The event payload — required for inline events. Mutually exclusive with {@link
         * #contentRef}.
         */
        public WriteRequestBuilder payload(byte[] payload) {
            this.payload = Objects.requireNonNull(payload, "payload");
            return this;
        }

        /**
         * Attach a by-reference content descriptor to this write (PM.01, spec v2.4). The event's
         * payload becomes the canonical encoding of the {@link io.onde.protocol.content.ContentRef}
         * and its {@code schema_hash} is set to {@link
         * io.onde.protocol.content.ContentRefSchema#SCHEMA_HASH}. Mutually exclusive with {@link
         * #payload}.
         *
         * <p>The SDK does NOT fetch the referenced content — customer storage is authoritative.
         * Applications hash their content with {@link io.onde.protocol.content.OndeContent#hash}
         * (or any SHA-256 streaming primitive) and pass the digest plus URI plus size plus type.
         */
        public WriteRequestBuilder contentRef(io.onde.protocol.content.ContentRef ref) {
            this.contentRef = Objects.requireNonNull(ref, "ref");
            return this;
        }

        /** Convenience that builds the {@link io.onde.protocol.content.ContentRef} inline. */
        public WriteRequestBuilder contentRef(
                String uri, byte[] contentHash, long contentSize, String contentType) {
            return contentRef(
                    new io.onde.protocol.content.ContentRef(
                            uri, contentHash, contentSize, contentType));
        }

        /** Optional dedup token. Pass {@code null} to skip the dedup index entirely. */
        public WriteRequestBuilder idempotencyToken(byte[] token) {
            this.idempotencyToken = token;
            return this;
        }

        /**
         * Explicit causal predecessors. Calling this — even with an empty list — disables the
         * automatic {@link CausalContext} fallback for this write. Pass varargs or a list.
         */
        public WriteRequestBuilder intendedAfter(EventHash... hashes) {
            Objects.requireNonNull(hashes, "hashes");
            return intendedAfter(List.of(hashes));
        }

        /** {@inheritDoc} */
        public WriteRequestBuilder intendedAfter(List<EventHash> hashes) {
            Objects.requireNonNull(hashes, "hashes");
            this.intendedAfter = List.copyOf(hashes);
            this.intendedAfterExplicit = true;
            return this;
        }

        /**
         * Commit the write. Returns the resulting {@link OndeEvent} on a fresh write, or — if a
         * dedup token was supplied and matched a prior event — looks up the prior event from the
         * chain and returns it.
         *
         * <p>If {@link #intendedAfter(EventHash...)} (or its list form) was not called, the builder
         * folds in {@link CausalContext#currentCausalHashes()} from the calling scope — the killer
         * feature that frees user code from having to plumb hashes through. An explicitly-empty
         * {@code intendedAfter} call disables the fallback and writes with no declared
         * predecessors.
         */
        public OndeEvent send() throws IOException {
            if (payload == null && contentRef == null) {
                throw new NullPointerException(
                        "either .payload(...) or .contentRef(...) must be set before .send()");
            }
            if (payload != null && contentRef != null) {
                throw new IllegalStateException(
                        "payload and contentRef are mutually exclusive — pick one mode");
            }
            List<EventHash> resolved =
                    intendedAfterExplicit ? intendedAfter : CausalContext.currentCausalHashes();
            WriteResult result;
            if (contentRef != null) {
                result = producer.context.writeRefEvent(contentRef, idempotencyToken, resolved);
            } else {
                // F-STORE-QUERY-1 wiring (item 1): route through the 4-arg writeEvent so
                // eventType lands in cf_type_time. Empty string (the default) preserves
                // byte-identical behaviour with the legacy 3-arg overload.
                result =
                        producer.context.writeEvent(
                                payload, eventType, idempotencyToken, resolved);
            }
            if (result instanceof WriteResult.Written written) {
                return written.event();
            }
            if (result instanceof WriteResult.Deduplicated dedup) {
                // Dedup hit — the prior event with this token was already committed. Walk the
                // chain to surface the canonical event. The walk is bounded by the chain's
                // length; for typical idempotency-keyed workloads this is a few-step lookup.
                return resolveDeduplicatedEvent(producer.context, dedup.eventHash());
            }
            throw new IllegalStateException("unknown WriteResult variant: " + result);
        }

        private static OndeEvent resolveDeduplicatedEvent(ProducerContext context, EventHash hash) {
            for (var it = context.events(); it.hasNext(); ) {
                OndeEvent e = it.next();
                if (e.hash().equals(hash)) {
                    return e;
                }
            }
            // The dedup index pointed at a hash that the chain walk could not find. This is an
            // I3 violation (dedup table out of sync with the chain) — fail loudly so the
            // operator notices instead of silently returning null.
            throw new UncheckedIOException(
                    new IOException(
                            "dedup index referenced "
                                    + hash
                                    + " but the chain does not contain that event — invariant"
                                    + " I3 (no duplicate ack per idempotency token) is broken"));
        }

        /** Test-visible accessor — useful to assert the resolved list before {@code send}. */
        List<EventHash> resolvedIntendedAfter() {
            return intendedAfterExplicit
                    ? List.copyOf(intendedAfter)
                    : List.copyOf(new ArrayList<>(CausalContext.currentCausalHashes()));
        }
    }
}
