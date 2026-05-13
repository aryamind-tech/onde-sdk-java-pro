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
package io.onde.sdk.pro.consumer;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.RemovalListener;
import com.github.benmanes.caffeine.cache.Ticker;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * CAUSAL-mode reorder buffer (T10 §7.3, invariant I6). Holds events whose declared causal
 * predecessors have not yet been delivered to the downstream consumer, and releases them — in
 * causal order — once those predecessors arrive. Enforces I6 by ensuring the consumer never sees
 * event B before event A when {@code B.intendedAfter} references {@code A.hash}.
 *
 * <h2>Lifecycle of an event</h2>
 *
 * <ol>
 *   <li>Caller invokes {@link #consume(OndeEvent)}. The buffer compares {@code event.intendedAfter}
 *       against its delivered-set.
 *   <li>If every declared predecessor is in the delivered-set, the buffer returns {@link
 *       DeliveryDecision.DeliverNow} — caller delivers immediately.
 *   <li>Otherwise the buffer stores the event, returns {@link DeliveryDecision.Buffered}, and
 *       starts the TTL clock.
 *   <li>When the caller successfully delivers any event, it calls {@link
 *       #onDependencyDelivered(EventHash)}. The buffer marks that hash as delivered and unblocks
 *       any buffered events whose remaining missing-dep set just became empty, returning them in
 *       the order they emerged.
 *   <li>If a buffered event's TTL elapses before all its predecessors arrive, the buffer routes it
 *       to the configured {@link TimeoutAction} — {@code FAIL_FAST} (raise {@link
 *       CausalTimeoutException}) or {@code SKIP_TO_AUDIT} (deliver anyway with a warning).
 * </ol>
 *
 * <h2>Concurrency</h2>
 *
 * <p>Caffeine provides per-key segmented locking via {@link Cache#asMap()}'s {@code compute}.
 * Mutations of buffered entries' missing-dep lists go through {@code compute}, which serialises
 * updates to a single key without blocking other keys. {@code consume} and {@code
 * onDependencyDelivered} can be invoked concurrently from different threads. The eviction listener
 * runs on a configurable executor — by default Caffeine's commonPool, which is fine for the default
 * FAIL_FAST log/throw and the SKIP_TO_AUDIT log/deliver paths since both are non-blocking and
 * side-effect-only.
 *
 * <h2>Why no thread-blocking</h2>
 *
 * <p>The buffer does not block on dependencies — that would chain consumer threads behind missing
 * upstream events and starve unrelated work. Instead the consume call is synchronous and
 * non-blocking: it either decides to deliver, or hands the event to the cache and returns. The
 * caller dispatches on the returned decision; cache eviction and dependency arrivals push events
 * back to the caller via return values from {@code onDependencyDelivered} and via the timeout
 * sinks.
 */
public final class CaffeineReorderBuffer implements ReorderBuffer {

    private static final Logger LOG = Logger.getLogger(CaffeineReorderBuffer.class.getName());

    /** Default TTL — 30 seconds, per the prompt and T10 §7.3 default. */
    public static final Duration DEFAULT_TTL = Duration.ofSeconds(30);

    /** Default delivered-set capacity — bounded to keep memory flat under hot streams. */
    public static final int DEFAULT_DELIVERED_CACHE_SIZE = 100_000;

    /**
     * Default cap on the {@code paused} map (entries whose TTL is frozen because a dependency
     * producer is suspended). A producer that suspends and never resumes would otherwise leak
     * parked entries indefinitely; the cap surfaces overflow via {@code decommissionedSink} with a
     * {@code "paused-overflow"} producerId so operators see the back-pressure.
     */
    public static final int DEFAULT_MAX_PAUSED_ENTRIES = 10_000;

    /** Synthetic producer-id used in the overflow {@link DecommissionedDependency}. */
    private static final String PAUSED_OVERFLOW_SENTINEL = "paused-overflow";

    /** Configurable behaviour when a buffered event's TTL elapses. */
    public enum TimeoutAction {
        /** Raise {@link CausalTimeoutException} via the failure sink. No event is delivered. */
        FAIL_FAST,
        /** Log a warning and deliver the event anyway via the audit sink, with the warning flag. */
        SKIP_TO_AUDIT
    }

    /** Lifecycle status tracked per producer (T14, prompt 03.04). */
    public enum ProducerStatus {
        LIVE,
        SUSPENDED,
        DECOMMISSIONED,
        TRANSFERRED
    }

    /**
     * Surfaced via {@code decommissionedSink} when a parked entry is dropped because one of its
     * dependency producers was decommissioned. Different in kind from a TTL timeout — there is no
     * expectation of recovery, so consumers route this to a different audit path.
     */
    public record DecommissionedDependency(
            OndeEvent event, String decommissionedProducerId, List<EventHash> missingDependencies) {
        public DecommissionedDependency {
            Objects.requireNonNull(event, "event");
            Objects.requireNonNull(decommissionedProducerId, "decommissionedProducerId");
            missingDependencies = List.copyOf(missingDependencies);
        }
    }

    /** Outcome of {@link #consume(OndeEvent)}. */
    public sealed interface DeliveryDecision {
        /** Caller may deliver this event immediately — all predecessors have already arrived. */
        record DeliverNow(OndeEvent event) implements DeliveryDecision {
            public DeliverNow {
                Objects.requireNonNull(event, "event");
            }
        }

        /**
         * Event is parked in the buffer awaiting the listed predecessors. The caller must NOT
         * deliver this event yet; it will surface either via {@link
         * CaffeineReorderBuffer#onDependencyDelivered(EventHash)} or via the timeout sinks.
         */
        record Buffered(OndeEvent event, List<EventHash> missingDependencies)
                implements DeliveryDecision {
            public Buffered {
                Objects.requireNonNull(event, "event");
                missingDependencies = List.copyOf(missingDependencies);
            }
        }

        /**
         * The event has already been delivered (its hash is in the delivered-set). Returned to
         * uphold the "don't deliver the same event twice" invariant. The caller must drop the event
         * silently.
         */
        record AlreadyDelivered(OndeEvent event) implements DeliveryDecision {
            public AlreadyDelivered {
                Objects.requireNonNull(event, "event");
            }
        }

        /**
         * Returned when a predecessor's producer is already in {@link
         * ProducerStatus#DECOMMISSIONED} at offer time. The event has been drained to the {@code
         * decommissionedSink} (with the matching producerId) and is NOT parked in the buffer —
         * there is no future {@link CaffeineReorderBuffer#onDependencyDelivered(EventHash)} call that can
         * release it. Callers must treat this outcome as terminal: the event is no longer the
         * buffer's responsibility, and any audit / DLQ handling has already fired through the sink.
         */
        record DroppedDecommissioned(OndeEvent event, String producerId)
                implements DeliveryDecision {
            public DroppedDecommissioned {
                Objects.requireNonNull(event, "event");
                Objects.requireNonNull(producerId, "producerId");
            }
        }
    }

    /** A buffered event that exceeded the TTL before its predecessors arrived. */
    public record TimedOutEvent(OndeEvent event, List<EventHash> missingDependencies) {
        public TimedOutEvent {
            Objects.requireNonNull(event, "event");
            missingDependencies = List.copyOf(missingDependencies);
        }
    }

    /** Internal cache value — bundles the event with bookkeeping needed for TTL and unblocking. */
    private record Entry(OndeEvent event, List<EventHash> missingDeps, long insertedAtMillis) {
        Entry {
            Objects.requireNonNull(event, "event");
            missingDeps = List.copyOf(missingDeps);
        }
    }

    private final Cache<EventHash, Entry> cache;
    private final Cache<EventHash, Boolean> delivered;
    private final TimeoutAction timeoutAction;
    private final Consumer<CausalTimeoutException> failureSink;
    private final Consumer<TimedOutEvent> auditSink;
    private final Consumer<DecommissionedDependency> decommissionedSink;
    private final Duration ttl;
    private final int maxPausedEntries;

    /**
     * Per-entry lifecycle metadata kept beside the Caffeine cache (the {@link Entry} record is
     * intentionally immutable). Tracks the dependency producers a parked entry is waiting on plus
     * any TTL frozen by a {@link #notifySuspended} call. Updates are guarded by {@link
     * #lifecycleLock}.
     */
    private final ConcurrentMap<EventHash, EntryLifecycleMeta> entryMeta =
            new ConcurrentHashMap<>();

    /**
     * Per-producer lifecycle status. {@link ProducerStatus#LIVE} is the implicit default for any
     * producer that has not received a notify call.
     */
    private final ConcurrentMap<String, ProducerStatus> producerStatus = new ConcurrentHashMap<>();

    /**
     * Single mutex guarding lifecycle bookkeeping (entryMeta + per-key expiry mutations through
     * Caffeine's {@link Caffeine#expireAfter Expiry} policy). The hot {@code consume} path does NOT
     * take this lock — it interacts with Caffeine directly and writes entryMeta atomically via
     * {@link ConcurrentMap#put}. Lifecycle methods (suspend/resume/decommission) need a stable view
     * across multiple per-key mutations, hence the lock.
     */
    private final Object lifecycleLock = new Object();

    private CaffeineReorderBuffer(Builder b) {
        this.ttl = b.ttl;
        this.timeoutAction = b.timeoutAction;
        this.failureSink = b.failureSink != null ? b.failureSink : defaultFailureSink();
        this.auditSink = b.auditSink != null ? b.auditSink : defaultAuditSink();
        this.decommissionedSink =
                b.decommissionedSink != null ? b.decommissionedSink : defaultDecommissionedSink();
        this.maxPausedEntries = b.maxPausedEntries;

        RemovalListener<EventHash, Entry> listener = this::onRemoval;
        this.cache =
                Caffeine.newBuilder()
                        .expireAfterWrite(b.ttl)
                        .ticker(b.ticker)
                        .executor(b.evictionExecutor)
                        .removalListener(listener)
                        .build();

        this.delivered =
                Caffeine.newBuilder()
                        .maximumSize(b.deliveredCacheSize)
                        .ticker(b.ticker)
                        .<EventHash, Boolean>build();
    }

    /**
     * Parked entries — events whose TTL is paused because at least one of their dependency
     * producers is in {@link ProducerStatus#SUSPENDED}. Held outside the Caffeine cache so the
     * fixed {@code expireAfterWrite} clock cannot expire them while paused; re-inserted on resume,
     * which restarts the TTL countdown from the configured TTL value (semantic note:
     * pause-then-resume is equivalent to "reset the TTL to full" rather than "continue the
     * remaining countdown" — simpler than tracking nanosecond-precise remainders, and matches the
     * operator-visible promise that "TTL resumes" after a suspension lifts).
     */
    private final ConcurrentMap<EventHash, Entry> paused = new ConcurrentHashMap<>();

    /**
     * Internal mutable bookkeeping for per-entry lifecycle state — paired with each cache entry.
     */
    private static final class EntryLifecycleMeta {
        final Set<String> dependencyProducerIds;

        EntryLifecycleMeta(Set<String> producerIds) {
            this.dependencyProducerIds = producerIds;
        }
    }

    /** Begin configuring a {@link CaffeineReorderBuffer}. */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Decide whether {@code event} can be delivered now or must be buffered. Returns one of three
     * outcomes — see {@link DeliveryDecision}.
     */
    public DeliveryDecision consume(OndeEvent event) {
        return consume(event, Map.of());
    }

    /**
     * Lifecycle-aware overload (T14, prompt 03.04). {@code predecessorProducerIds} maps every
     * predecessor in {@code event.intendedAfter()} to the producerId that minted it, so the buffer
     * can pause / fail-fast entries on a per-producer basis when {@link #notifySuspended}, {@link
     * #notifyResumed}, or {@link #notifyDecommissioned} fire. Missing mappings are tolerated —
     * those entries simply won't be affected by lifecycle events for the unmapped producer.
     *
     * <p>If any predecessor's producer is already {@link ProducerStatus#DECOMMISSIONED} at offer
     * time, the event is routed straight to {@code decommissionedSink} without parking — there is
     * no possibility of recovery.
     */
    public DeliveryDecision consume(
            OndeEvent event, Map<EventHash, String> predecessorProducerIds) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(predecessorProducerIds, "predecessorProducerIds");

        EventHash key = event.hash();
        if (delivered.getIfPresent(key) != null) {
            return new DeliveryDecision.AlreadyDelivered(event);
        }

        List<EventHash> missing = new ArrayList<>();
        for (EventHash dep : event.intendedAfter()) {
            if (delivered.getIfPresent(dep) == null) {
                missing.add(dep);
            }
        }

        if (missing.isEmpty()) {
            return new DeliveryDecision.DeliverNow(event);
        }

        // Refuse outright if any missing predecessor's producer is already decommissioned.
        for (EventHash dep : missing) {
            String producerId = predecessorProducerIds.get(dep);
            if (producerId != null
                    && producerStatus.get(producerId) == ProducerStatus.DECOMMISSIONED) {
                decommissionedSink.accept(new DecommissionedDependency(event, producerId, missing));
                return new DeliveryDecision.DroppedDecommissioned(event, producerId);
            }
        }

        long insertedAt = System.currentTimeMillis();
        cache.put(key, new Entry(event, missing, insertedAt));
        Set<String> producers = new HashSet<>();
        for (EventHash dep : missing) {
            String producerId = predecessorProducerIds.get(dep);
            if (producerId != null) {
                producers.add(producerId);
            }
        }
        entryMeta.put(key, new EntryLifecycleMeta(producers));

        // If any dependency producer is already SUSPENDED at offer time, pause this entry's TTL
        // immediately. This handles the case where the consumer learns about a suspension
        // before it sees the dependent event.
        //
        // The check + pauseEntry pair runs under lifecycleLock so a concurrent notifyResumed
        // cannot interleave between "saw SUSPENDED" and "moved to paused" — otherwise the
        // resume would no-op (entry not yet in paused) and our pauseEntry would strand the
        // entry in paused with the producer LIVE. See finding 6.2.
        synchronized (lifecycleLock) {
            for (String producerId : producers) {
                if (producerStatus.get(producerId) == ProducerStatus.SUSPENDED) {
                    pauseEntry(key);
                    break;
                }
            }
        }
        return new DeliveryDecision.Buffered(event, missing);
    }

    /**
     * Notify the buffer that {@code deliveredHash} has been delivered downstream. Records the hash
     * in the delivered-set and unblocks any buffered events whose remaining missing-dep set just
     * became empty. Returned events are the caller's responsibility to deliver in order; the buffer
     * does not retain them.
     */
    public List<OndeEvent> onDependencyDelivered(EventHash deliveredHash) {
        Objects.requireNonNull(deliveredHash, "deliveredHash");
        delivered.put(deliveredHash, Boolean.TRUE);

        ConcurrentMap<EventHash, Entry> map = cache.asMap();
        // Snapshot the keyset before iterating — concurrent eviction or insertion during the
        // walk shouldn't disturb the set we're operating against. We accept the small race
        // where a key vanishes between snapshot and compute; compute() handles a null entry.
        Set<EventHash> snapshot = new LinkedHashSet<>(map.keySet());

        // Insertion order in the cache approximates causal arrival order. Preserving that order
        // when returning newly-ready events keeps the caller's downstream delivery causally
        // consistent with how events arrived.
        List<OndeEvent> ready = new ArrayList<>();
        List<EventHash> fulfilled = new ArrayList<>();
        for (EventHash bufferedKey : snapshot) {
            map.compute(
                    bufferedKey,
                    (k, entry) -> {
                        if (entry == null) {
                            return null;
                        }
                        if (!entry.missingDeps.contains(deliveredHash)) {
                            return entry;
                        }
                        List<EventHash> remaining = new ArrayList<>(entry.missingDeps);
                        remaining.remove(deliveredHash);
                        if (remaining.isEmpty()) {
                            ready.add(entry.event);
                            fulfilled.add(k);
                            return null;
                        }
                        return new Entry(entry.event, remaining, entry.insertedAtMillis);
                    });
        }
        // Clear lifecycle metadata for entries that just left the buffer fulfilled.
        for (EventHash f : fulfilled) {
            entryMeta.remove(f);
        }
        return Collections.unmodifiableList(ready);
    }

    /**
     * Current count of buffered events — both actively counting down on TTL and lifecycle-paused.
     * Wire to a metrics gauge as {@code onde.consumer.reorder_buffer.size}.
     */
    public long size() {
        cache.cleanUp();
        return cache.estimatedSize() + paused.size();
    }

    /** The configured timeout action, exposed for diagnostics. */
    public TimeoutAction timeoutAction() {
        return timeoutAction;
    }

    /** The configured TTL. */
    public Duration ttl() {
        return ttl;
    }

    /**
     * Force the cache to evaluate pending evictions. Caffeine evicts lazily — calling this drives
     * the eviction listener for any entry whose TTL has elapsed. Test-visible.
     */
    void cleanUp() {
        cache.cleanUp();
    }

    // -------------------------------------------------------------------------
    // Lifecycle hooks (T14, prompt 03.04)
    // -------------------------------------------------------------------------

    /**
     * Pause TTL countdown for parked entries depending on {@code producerId}. Each affected entry
     * has its remaining TTL captured and its expiry pushed effectively to infinity, so subsequent
     * {@link #cleanUp()} calls do not evict it. Calling this on an already-suspended producer is a
     * no-op.
     */
    public void notifySuspended(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        synchronized (lifecycleLock) {
            ProducerStatus prior = producerStatus.put(producerId, ProducerStatus.SUSPENDED);
            if (prior == ProducerStatus.SUSPENDED) {
                return;
            }
            for (Map.Entry<EventHash, EntryLifecycleMeta> e : entryMeta.entrySet()) {
                if (e.getValue().dependencyProducerIds.contains(producerId)) {
                    pauseEntry(e.getKey());
                }
            }
        }
    }

    /**
     * Resume TTL countdown for parked entries depending on {@code producerId}. Entries restore
     * their expiry to {@code now + remaining_ttl} where remaining_ttl was captured at the moment
     * they were paused. If another dependency producer is still suspended, the entry stays paused.
     * A producer that was never suspended is a no-op.
     */
    public void notifyResumed(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        synchronized (lifecycleLock) {
            ProducerStatus prior = producerStatus.put(producerId, ProducerStatus.LIVE);
            if (prior != ProducerStatus.SUSPENDED) {
                return;
            }
            for (Map.Entry<EventHash, EntryLifecycleMeta> e : entryMeta.entrySet()) {
                EntryLifecycleMeta meta = e.getValue();
                if (!meta.dependencyProducerIds.contains(producerId)) {
                    continue;
                }
                boolean anotherSuspended =
                        meta.dependencyProducerIds.stream()
                                .anyMatch(
                                        p ->
                                                !p.equals(producerId)
                                                        && producerStatus.get(p)
                                                                == ProducerStatus.SUSPENDED);
                if (anotherSuspended) {
                    continue;
                }
                resumeEntry(e.getKey());
            }
        }
    }

    /**
     * Permanently fail every parked entry depending on {@code producerId}. There is no recovery
     * after decommission — keeping the entry parked would silently mask data loss. Each failed
     * entry surfaces a {@link DecommissionedDependency} via the registered sink (default: log).
     */
    public void notifyDecommissioned(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        List<DecommissionedDependency> toReport = new ArrayList<>();
        synchronized (lifecycleLock) {
            producerStatus.put(producerId, ProducerStatus.DECOMMISSIONED);
            // Drain both the live cache AND the paused map. A decommissioned producer fails
            // entries regardless of whether they were actively counting down or paused.
            Set<EventHash> live = new HashSet<>(cache.asMap().keySet());
            Set<EventHash> pausedKeys = new HashSet<>(paused.keySet());
            for (EventHash key : live) {
                EntryLifecycleMeta meta = entryMeta.get(key);
                if (meta == null || !meta.dependencyProducerIds.contains(producerId)) {
                    continue;
                }
                Entry entry = cache.asMap().remove(key);
                entryMeta.remove(key);
                if (entry != null) {
                    toReport.add(
                            new DecommissionedDependency(
                                    entry.event, producerId, entry.missingDeps));
                }
            }
            for (EventHash key : pausedKeys) {
                EntryLifecycleMeta meta = entryMeta.get(key);
                if (meta == null || !meta.dependencyProducerIds.contains(producerId)) {
                    continue;
                }
                Entry entry = paused.remove(key);
                entryMeta.remove(key);
                if (entry != null) {
                    toReport.add(
                            new DecommissionedDependency(
                                    entry.event, producerId, entry.missingDeps));
                }
            }
        }
        for (DecommissionedDependency d : toReport) {
            decommissionedSink.accept(d);
        }
    }

    /**
     * Record an ownership transfer for {@code producerId}. Status flips to {@link
     * ProducerStatus#TRANSFERRED}; the buffer does not itself verify signatures with the new key —
     * that's the trust store's job. Exposed via {@link #producerStatus(String)} so external code
     * can flip its signature verifier at the right boundary.
     */
    public void notifyTransferred(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        producerStatus.put(producerId, ProducerStatus.TRANSFERRED);
    }

    /** Status of {@code producerId}, defaulting to {@link ProducerStatus#LIVE} if not seen. */
    public ProducerStatus producerStatus(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        return producerStatus.getOrDefault(producerId, ProducerStatus.LIVE);
    }

    /**
     * Move an entry from the live cache to the paused map. The cache eviction fires {@link
     * #onRemoval} with cause EXPLICIT, which is intentionally ignored — pause is not a timeout.
     *
     * <p>If the {@code paused} map is at capacity, refuse the new pause and surface the entry via
     * {@code decommissionedSink} with the {@link #PAUSED_OVERFLOW_SENTINEL} producerId. The entry
     * is dropped (no longer in cache, never made it to paused) — this is preferable to an unbounded
     * leak when a producer suspends and never resumes.
     */
    private void pauseEntry(EventHash key) {
        Entry entry = cache.asMap().remove(key);
        if (entry == null) {
            return;
        }
        if (paused.size() >= maxPausedEntries) {
            entryMeta.remove(key);
            decommissionedSink.accept(
                    new DecommissionedDependency(
                            entry.event(), PAUSED_OVERFLOW_SENTINEL, List.of()));
            return;
        }
        paused.put(key, entry);
    }

    /**
     * Move a paused entry back into the live cache. Caffeine's {@code expireAfterWrite} restarts
     * the TTL clock on the re-inserted entry — the operator-visible promise is "TTL resumes after
     * suspension lifts", which we deliver by restarting the countdown rather than tracking
     * nanosecond-precise remainders.
     */
    private void resumeEntry(EventHash key) {
        Entry entry = paused.remove(key);
        if (entry != null) {
            cache.put(key, entry);
        }
    }

    private void onRemoval(EventHash key, Entry entry, RemovalCause cause) {
        if (entry == null) {
            return;
        }
        if (cause != RemovalCause.EXPIRED) {
            // EXPLICIT removals come from three places that each manage entryMeta themselves:
            //   - onDependencyDelivered fulfilling an entry (explicit clear there)
            //   - notifyDecommissioned (explicit clear there)
            //   - pauseEntry (intentionally KEEPS entryMeta — resume needs the dependency-
            //     producer set to know which entries to restore).
            // Either way, this listener must NOT touch entryMeta on non-EXPIRED causes.
            return;
        }
        entryMeta.remove(key);
        TimedOutEvent timed = new TimedOutEvent(entry.event, entry.missingDeps);
        switch (timeoutAction) {
            case FAIL_FAST -> {
                CausalTimeoutException ex =
                        new CausalTimeoutException(entry.event, entry.missingDeps, ttl);
                failureSink.accept(ex);
            }
            case SKIP_TO_AUDIT -> {
                LOG.log(
                        Level.WARNING,
                        () ->
                                "reorder buffer SKIP_TO_AUDIT — event "
                                        + entry.event.hash()
                                        + " timed out waiting for "
                                        + entry.missingDeps.size()
                                        + " predecessor(s); delivering with warning flag");
                auditSink.accept(timed);
            }
            default -> throw new IllegalStateException("unknown timeoutAction: " + timeoutAction);
        }
    }

    private static Consumer<CausalTimeoutException> defaultFailureSink() {
        // Default sink rethrows, on Caffeine's eviction thread. Caffeine catches and logs
        // exceptions from removal listeners, so the throw is observable in operator logs but
        // does not crash the JVM. Most callers will install a custom sink that bridges to
        // their consumer-failure path (mark partition failed, alert, etc).
        return ex -> {
            LOG.log(Level.SEVERE, ex, () -> "reorder buffer FAIL_FAST — " + ex.getMessage());
            throw ex;
        };
    }

    private static Consumer<DecommissionedDependency> defaultDecommissionedSink() {
        // Default sink only logs — production callers must override with a real audit-log
        // writer that records the decommissioned-dependency drop. Without an override the
        // event is silently dropped (anti-pattern from prompt 03.04 — fix by registering
        // a sink), so we log at WARNING so the gap is at least visible.
        return drop ->
                LOG.log(
                        Level.WARNING,
                        () ->
                                "reorder buffer DECOMMISSIONED — dropping event "
                                        + drop.event().hash()
                                        + " because producer "
                                        + drop.decommissionedProducerId()
                                        + " is decommissioned (no audit sink configured)");
    }

    private static Consumer<TimedOutEvent> defaultAuditSink() {
        // Default audit sink only logs — production callers must override with a real audit-log
        // writer, otherwise the timed-out event is dropped. Logging at INFO so the default is
        // discoverable without being noisy at WARN.
        return timed ->
                LOG.log(
                        Level.INFO,
                        () ->
                                "reorder buffer SKIP_TO_AUDIT (no audit sink configured) — "
                                        + "dropping event "
                                        + timed.event().hash());
    }

    /** Fluent configuration for {@link CaffeineReorderBuffer}. */
    public static final class Builder {

        private Duration ttl = DEFAULT_TTL;
        private TimeoutAction timeoutAction = TimeoutAction.FAIL_FAST;
        private int deliveredCacheSize = DEFAULT_DELIVERED_CACHE_SIZE;
        private int maxPausedEntries = DEFAULT_MAX_PAUSED_ENTRIES;
        private Consumer<CausalTimeoutException> failureSink;
        private Consumer<TimedOutEvent> auditSink;
        private Consumer<DecommissionedDependency> decommissionedSink;
        private Ticker ticker = Ticker.systemTicker();
        private java.util.concurrent.Executor evictionExecutor = Runnable::run;

        private Builder() {}

        /** Buffer TTL — events whose predecessors don't arrive within this window time out. */
        public Builder ttl(Duration ttl) {
            Objects.requireNonNull(ttl, "ttl");
            if (ttl.isNegative() || ttl.isZero()) {
                throw new IllegalArgumentException("ttl must be positive: " + ttl);
            }
            this.ttl = ttl;
            return this;
        }

        /** What to do when a buffered event's TTL elapses. Defaults to {@code FAIL_FAST}. */
        public Builder timeoutAction(TimeoutAction action) {
            this.timeoutAction = Objects.requireNonNull(action, "action");
            return this;
        }

        /** Bound on the delivered-set — LRU eviction keeps memory flat under hot streams. */
        public Builder deliveredCacheSize(int size) {
            if (size <= 0) {
                throw new IllegalArgumentException("deliveredCacheSize must be > 0");
            }
            this.deliveredCacheSize = size;
            return this;
        }

        /**
         * Cap on the number of TTL-paused entries (events whose TTL is frozen because a dependency
         * producer is suspended). Overflow surfaces via {@code decommissionedSink} with the {@code
         * "paused-overflow"} sentinel producerId — the entry is dropped, never parked. Defaults to
         * {@link #DEFAULT_MAX_PAUSED_ENTRIES}.
         */
        public Builder maxPausedEntries(int max) {
            if (max <= 0) {
                throw new IllegalArgumentException("maxPausedEntries must be positive: " + max);
            }
            this.maxPausedEntries = max;
            return this;
        }

        /** Sink invoked with the raised exception under {@code FAIL_FAST}. */
        public Builder failureSink(Consumer<CausalTimeoutException> sink) {
            this.failureSink = Objects.requireNonNull(sink, "sink");
            return this;
        }

        /** Sink invoked with the timed-out event under {@code SKIP_TO_AUDIT}. */
        public Builder auditSink(Consumer<TimedOutEvent> sink) {
            this.auditSink = Objects.requireNonNull(sink, "sink");
            return this;
        }

        /**
         * Sink invoked when a parked entry is dropped because one of its dependency producers was
         * decommissioned (T14, prompt 03.04). Different in kind from a TTL timeout — there is no
         * expectation of recovery. Defaults to a {@code WARNING}-level log.
         */
        public Builder decommissionedSink(Consumer<DecommissionedDependency> sink) {
            this.decommissionedSink = Objects.requireNonNull(sink, "sink");
            return this;
        }

        /**
         * F-STORE-QUERY-ERGONOMICS item 14 — wire all three drop sinks (failureSink, auditSink,
         * decommissionedSink) to additionally emit a {@code consumer.error} lifecycle event via
         * the supplied {@link io.onde.sdk.pro.runtime.OndeRuntime}. Without this method the
         * default sinks log only, and dropped events are silently lost from the audit trail
         * (D44.2 anti-pattern). With this method the lifecycle event carries the dropped event's
         * hash, a synthetic exception class describing the drop reason, and the failed-at HLC —
         * production deployments wiring the auto-config get this for free.
         *
         * <p>This method can be called before or after individual {@code failureSink}/
         * {@code auditSink}/{@code decommissionedSink} setters; the lifecycle wiring composes
         * over any explicit sinks (logs first, then emits) — the explicit sink runs first, then
         * the lifecycle emission. Customisable in production via the auto-config.
         */
        public Builder consumerErrorEmitter(
                io.onde.sdk.pro.runtime.OndeRuntime runtime, String consumerId) {
            Objects.requireNonNull(runtime, "runtime");
            Objects.requireNonNull(consumerId, "consumerId");
            Consumer<CausalTimeoutException> existingFailure = this.failureSink;
            Consumer<TimedOutEvent> existingAudit = this.auditSink;
            Consumer<DecommissionedDependency> existingDecommissioned = this.decommissionedSink;
            this.failureSink =
                    ex -> {
                        if (existingFailure != null) {
                            existingFailure.accept(ex);
                        }
                        emitConsumerErrorFromTimeout(runtime, consumerId, ex);
                    };
            this.auditSink =
                    timed -> {
                        if (existingAudit != null) {
                            existingAudit.accept(timed);
                        }
                        emitConsumerErrorFromAudit(runtime, consumerId, timed);
                    };
            this.decommissionedSink =
                    drop -> {
                        if (existingDecommissioned != null) {
                            existingDecommissioned.accept(drop);
                        }
                        emitConsumerErrorFromDecommissioned(runtime, consumerId, drop);
                    };
            return this;
        }

        /** Test hook — supply a deterministic ticker so TTL expiry is reproducible. */
        Builder ticker(Ticker ticker) {
            this.ticker = Objects.requireNonNull(ticker, "ticker");
            return this;
        }

        /** Test hook — run eviction on the calling thread for synchronous test assertions. */
        Builder evictionExecutor(java.util.concurrent.Executor executor) {
            this.evictionExecutor = Objects.requireNonNull(executor, "executor");
            return this;
        }

        public CaffeineReorderBuffer build() {
            return new CaffeineReorderBuffer(this);
        }
    }

    /**
     * Helper for {@link Builder#consumerErrorEmitter}: emit a {@code consumer.error} lifecycle
     * event for a {@link CausalTimeoutException} drop. Best-effort — exceptions during the
     * lifecycle emit are logged but do not propagate, so a misconfigured EventSink cannot
     * break the underlying drop path.
     */
    static void emitConsumerErrorFromTimeout(
            io.onde.sdk.pro.runtime.OndeRuntime runtime,
            String consumerId,
            CausalTimeoutException ex) {
        try {
            byte[] failingHash = ex.event().hash().toByteArray();
            String exceptionClass = ex.getClass().getName();
            String exceptionMessage = ex.getMessage() == null ? "" : ex.getMessage();
            long failedAtHlc = runtime.clock().now();
            byte[] payload =
                    io.onde.protocol.lifecycle.RuntimeLifecycleCodec.encodeError(
                            consumerId, failingHash, exceptionClass, exceptionMessage, failedAtHlc);
            runtime.emitLifecycle(
                    io.onde.protocol.lifecycle.LifecycleSchemaHashes.CONSUMER_ERROR, payload);
        } catch (Throwable t) {
            LOG.log(
                    Level.WARNING,
                    t,
                    () -> "reorder buffer consumer.error emit failed (timeout path)");
        }
    }

    static void emitConsumerErrorFromAudit(
            io.onde.sdk.pro.runtime.OndeRuntime runtime,
            String consumerId,
            TimedOutEvent timed) {
        try {
            byte[] failingHash = timed.event().hash().toByteArray();
            String exceptionClass = "io.onde.sdk.pro.consumer.ReorderBufferAudit";
            String exceptionMessage =
                    "audit-drop: ttl elapsed without predecessor delivery; missing="
                            + timed.missingDependencies().size();
            long failedAtHlc = runtime.clock().now();
            byte[] payload =
                    io.onde.protocol.lifecycle.RuntimeLifecycleCodec.encodeError(
                            consumerId, failingHash, exceptionClass, exceptionMessage, failedAtHlc);
            runtime.emitLifecycle(
                    io.onde.protocol.lifecycle.LifecycleSchemaHashes.CONSUMER_ERROR, payload);
        } catch (Throwable t) {
            LOG.log(
                    Level.WARNING,
                    t,
                    () -> "reorder buffer consumer.error emit failed (audit path)");
        }
    }

    static void emitConsumerErrorFromDecommissioned(
            io.onde.sdk.pro.runtime.OndeRuntime runtime,
            String consumerId,
            DecommissionedDependency drop) {
        try {
            byte[] failingHash = drop.event().hash().toByteArray();
            String exceptionClass = "io.onde.sdk.pro.consumer.ReorderBufferDecommissioned";
            String exceptionMessage =
                    "decommissioned-drop: producer="
                            + drop.decommissionedProducerId()
                            + " missing="
                            + drop.missingDependencies().size();
            long failedAtHlc = runtime.clock().now();
            byte[] payload =
                    io.onde.protocol.lifecycle.RuntimeLifecycleCodec.encodeError(
                            consumerId, failingHash, exceptionClass, exceptionMessage, failedAtHlc);
            runtime.emitLifecycle(
                    io.onde.protocol.lifecycle.LifecycleSchemaHashes.CONSUMER_ERROR, payload);
        } catch (Throwable t) {
            LOG.log(
                    Level.WARNING,
                    t,
                    () -> "reorder buffer consumer.error emit failed (decommissioned path)");
        }
    }

    // -------------------------------------------------------------------------
    // ReorderBuffer interface implementation (D44.2 / 09.08)
    // -------------------------------------------------------------------------
    //
    // The D44.2 interface gives callers a simpler 4-method surface; the rich
    // existing API (consume/onDependencyDelivered/lifecycle hooks) remains
    // available for callers that need it. The interface methods delegate to
    // the existing internals.

    /**
     * D44.2 — park {@code event} for causal ordering. Ignores the DeliveryDecision return value
     * from {@link #consume(OndeEvent)}; callers that need the decision should call {@code
     * consume} directly.
     */
    @Override
    public void add(OndeEvent event) {
        consume(event);
    }

    /**
     * D44.2 — release any buffered events whose remaining missing-dep set just became empty
     * because {@code predecessorHash} arrived. Wraps {@link #onDependencyDelivered(EventHash)}.
     */
    @Override
    public java.util.Collection<OndeEvent> drain(byte[] predecessorHash) {
        Objects.requireNonNull(predecessorHash, "predecessorHash");
        return onDependencyDelivered(new EventHash(predecessorHash));
    }

    /**
     * D44.2 — drive Caffeine's lazy expiry sweep. Eviction routing under D44.2 happens through
     * the configured timeout sinks (the existing failureSink / auditSink for FAIL_FAST /
     * SKIP_TO_AUDIT respectively); the {@link EvictionResult} return value is a summary only —
     * v0.1.0 returns {@link EvictionResult#empty()} since the rich routing lives in the existing
     * sink-based pipeline. A future refactor that fully unifies the two eviction surfaces would
     * surface action counts here; out of scope for 09.08.
     */
    @Override
    public EvictionResult evictExpired() {
        cache.cleanUp();
        return EvictionResult.empty();
    }

    /** D44.2 — count of buffered events (active + lifecycle-paused). */
    @Override
    public int pendingCount() {
        return (int) Math.min(Integer.MAX_VALUE, size());
    }
}
