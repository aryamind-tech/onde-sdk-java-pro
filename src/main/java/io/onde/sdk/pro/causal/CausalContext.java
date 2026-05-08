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
package io.onde.sdk.pro.causal;

import io.onde.protocol.event.EventHash;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;

/**
 * Per-call causal context for SDK producer writes (T10 §7.3, prompt 03.01). Holds the set of {@link
 * EventHash}es a piece of producer code is currently "responding to" — the events it just consumed,
 * the events an aggregation is folding together — so that any new event written inside the scope
 * automatically declares those hashes as its {@code intended_after} predecessors.
 *
 * <h2>How it's wired</h2>
 *
 * <p>The current scope is held in a {@link ScopedValue}{@code <List<EventHash>>}. Consumer
 * frameworks (and aggregation producers) wrap the user callback in {@link
 * #runWithCausalContext(EventHash, Runnable)} (or one of the multi-hash overloads) so the user
 * never has to plumb hashes through their business logic. When the inner code invokes a producer
 * write without an explicit {@code intendedAfter}, the SDK looks up {@link #currentCausalHashes()}
 * and folds the result into the new event's preimage — making the causal-graph reference part of
 * the event's hash, not a metadata side-band.
 *
 * <h2>Why ScopedValue and not ThreadLocal</h2>
 *
 * <p>Onde producer code typically runs on virtual threads spawned by a consumer dispatcher. {@link
 * ThreadLocal} works on a virtual thread but {@link InheritableThreadLocal} does not propagate
 * cleanly across {@code Thread.ofVirtual()} boundaries inside structured concurrency, and even
 * plain ThreadLocals create a per-virtual-thread allocation that the JVM warns about. {@link
 * ScopedValue} is the JEP-446/JEP-481 replacement designed for exactly this lifecycle: bound inside
 * a stack frame, automatically inherited by structured-concurrency child threads, with no
 * per-thread state.
 *
 * <h2>Nesting and accumulation</h2>
 *
 * <p>Nested scopes <strong>accumulate</strong>. If an outer scope binds {@code [A]} and an inner
 * scope adds {@code B}, code inside the inner scope sees {@code [A, B]}. This matches the
 * Aggregation Producer pattern (T11/T12): a producer that consumes A and B and emits C must record
 * both predecessors on C. The accumulation is order-preserving so the resulting list is
 * deterministic and the canonical hash preimage stays stable across runs.
 *
 * <p>Hashes are deduplicated per scope: re-entering a scope with a hash already on the stack does
 * not duplicate it. This keeps {@link EventHash} lists tight on long causal chains.
 */
public final class CausalContext {

    /**
     * The current causal context. {@code List.copyOf} is applied at every binding site so the list
     * captured by the {@code ScopedValue} is immutable — no caller can mutate the bound value
     * mid-scope.
     */
    private static final ScopedValue<List<EventHash>> CURRENT = ScopedValue.newInstance();

    private CausalContext() {
        // utility class — not instantiable
    }

    /**
     * The current causal-context hash list, or {@link List#of()} when no scope is active. The
     * returned list is immutable; callers may pass it directly into a producer write builder
     * without further copying.
     */
    public static List<EventHash> currentCausalHashes() {
        return CURRENT.isBound() ? CURRENT.get() : List.of();
    }

    /** True iff this thread is executing inside a {@link #runWithCausalContext} scope. */
    public static boolean isInCausalContext() {
        return CURRENT.isBound();
    }

    // -------------------------------------------------------------------------
    // Runnable-shaped scopes (no return value)
    // -------------------------------------------------------------------------

    /**
     * Bind {@code newHashes} on top of any existing causal context for the duration of {@code
     * action}. Inside {@code action}, {@link #currentCausalHashes()} returns {@code outer ∪
     * newHashes} preserving insertion order. {@code outer} is the value bound by an enclosing scope
     * (empty if none).
     */
    public static void runWithCausalContext(List<EventHash> newHashes, Runnable action) {
        Objects.requireNonNull(newHashes, "newHashes");
        Objects.requireNonNull(action, "action");
        List<EventHash> merged = mergeWithCurrent(newHashes);
        ScopedValue.where(CURRENT, merged).run(action);
    }

    /** Convenience — bind a single hash for the duration of {@code action}. */
    public static void runWithCausalContext(EventHash hash, Runnable action) {
        Objects.requireNonNull(hash, "hash");
        runWithCausalContext(List.of(hash), action);
    }

    // -------------------------------------------------------------------------
    // Callable-shaped scopes (with return value)
    // -------------------------------------------------------------------------

    /**
     * Callable variant of {@link #runWithCausalContext(List, Runnable)} for scopes that must return
     * a value (typical for an aggregation handler that produces an output event).
     */
    public static <R> R callWithCausalContext(List<EventHash> newHashes, Callable<R> action)
            throws Exception {
        Objects.requireNonNull(newHashes, "newHashes");
        Objects.requireNonNull(action, "action");
        List<EventHash> merged = mergeWithCurrent(newHashes);
        return ScopedValue.where(CURRENT, merged).call(action);
    }

    /** Convenience — bind a single hash for the duration of {@code action}. */
    public static <R> R callWithCausalContext(EventHash hash, Callable<R> action) throws Exception {
        Objects.requireNonNull(hash, "hash");
        return callWithCausalContext(List.of(hash), action);
    }

    // -------------------------------------------------------------------------
    // Internal — accumulation logic
    // -------------------------------------------------------------------------

    private static List<EventHash> mergeWithCurrent(List<EventHash> incoming) {
        List<EventHash> existing = currentCausalHashes();
        if (incoming.isEmpty()) {
            return existing;
        }
        if (existing.isEmpty()) {
            return List.copyOf(incoming);
        }
        // Order-preserving union: existing first (outer scope's hashes), then any new hashes
        // not already present. Dedup keeps long causal chains bounded.
        List<EventHash> merged = new ArrayList<>(existing.size() + incoming.size());
        merged.addAll(existing);
        for (EventHash h : incoming) {
            Objects.requireNonNull(h, "hash element");
            if (!merged.contains(h)) {
                merged.add(h);
            }
        }
        return List.copyOf(merged);
    }
}
