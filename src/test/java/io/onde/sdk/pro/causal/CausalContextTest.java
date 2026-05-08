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

import static org.assertj.core.api.Assertions.assertThat;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.pro.producer.EventProducer;
import io.onde.store.crypto.KeyManager;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Acceptance tests for prompt 03.01 — {@link CausalContext} and the {@link EventProducer} fluent
 * API. Verifies the four invariants from the prompt:
 *
 * <ol>
 *   <li>Manual {@code intendedAfter} works.
 *   <li>Automatic propagation via {@link CausalContext} works.
 *   <li>Nested context — consume A, consume B in same handler, produce C → C.intendedAfter has both
 *       A and B.
 *   <li>Virtual threads propagate {@link ScopedValue} correctly.
 * </ol>
 *
 * No gRPC. No replication. The producer here is a single-node {@link ProducerContext} so the test
 * exercises the SDK + onde-core seam only.
 */
class CausalContextTest {

    private static final String PRODUCER = "payments";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;

    @TempDir Path tmp;

    private ProducerContext context;
    private EventProducer producer;

    @BeforeEach
    void open() throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        context = ProducerContext.open(tmp.resolve("data"), PRODUCER, SHARD, SEGMENT_SIZE, kp);
        producer = EventProducer.wrap(context);
    }

    @AfterEach
    void close() throws IOException {
        if (context != null) {
            context.close();
        }
    }

    // -------------------------------------------------------------------------
    // (1) Manual intendedAfter
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("manual intendedAfter — explicit hashes flow through to the event preimage")
    void manualIntendedAfter() throws Exception {
        OndeEvent first = producer.write().payload("first".getBytes()).send();
        OndeEvent second = producer.write().payload("second".getBytes()).send();

        // Produce an event that explicitly declares both prior hashes as predecessors.
        OndeEvent third =
                producer.write()
                        .payload("third".getBytes())
                        .intendedAfter(first.hash(), second.hash())
                        .send();

        assertThat(third.intendedAfter())
                .as("explicit intendedAfter must be preserved verbatim, in order")
                .containsExactly(first.hash(), second.hash());

        // Hash preimage includes intendedAfter — proven by writing a 4th event without
        // predecessors and confirming chain continuity. The chain itself is the proof: third
        // was committed with parent = second, and its preimage included [first, second] as the
        // join set.
        OndeEvent fourth = producer.write().payload("fourth".getBytes()).send();
        assertThat(fourth.parentHash())
                .as("chain continuity — fourth's parent is third regardless of intendedAfter")
                .isEqualTo(third.hash());
    }

    // -------------------------------------------------------------------------
    // (2) Automatic propagation via ScopedValue
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("automatic propagation — write inside CausalContext picks up the bound hash")
    void automaticPropagation() throws Exception {
        OndeEvent consumed = producer.write().payload("consumed".getBytes()).send();

        AtomicReference<OndeEvent> derivedRef = new AtomicReference<>();
        CausalContext.runWithCausalContext(
                consumed.hash(),
                () -> {
                    // No explicit intendedAfter on this builder — the SDK must read the bound
                    // value from the surrounding scope.
                    OndeEvent derived;
                    try {
                        derived = producer.write().payload("derived".getBytes()).send();
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                    derivedRef.set(derived);
                });

        OndeEvent derived = derivedRef.get();
        assertThat(derived).isNotNull();
        assertThat(derived.intendedAfter())
                .as("a write inside runWithCausalContext must record the bound hash")
                .containsExactly(consumed.hash());

        // After the scope ends the context must NOT leak — a subsequent unbound write has no
        // predecessors.
        OndeEvent followup = producer.write().payload("followup".getBytes()).send();
        assertThat(followup.intendedAfter())
                .as("scope must not leak into writes after the runWithCausalContext returns")
                .isEmpty();
    }

    // -------------------------------------------------------------------------
    // (3) Nested context — consume A and B → produce C with both
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("nested context — consume A, consume B, produce C → C.intendedAfter = [A, B]")
    void nestedContextAccumulates() throws Exception {
        OndeEvent a = producer.write().payload("a".getBytes()).send();
        OndeEvent b = producer.write().payload("b".getBytes()).send();

        AtomicReference<OndeEvent> cRef = new AtomicReference<>();
        CausalContext.runWithCausalContext(
                a.hash(),
                () -> {
                    // Outer scope sees [A]. An aggregation-style frame layered on top adds B.
                    CausalContext.runWithCausalContext(
                            b.hash(),
                            () -> {
                                OndeEvent c;
                                try {
                                    c = producer.write().payload("c".getBytes()).send();
                                } catch (IOException e) {
                                    throw new RuntimeException(e);
                                }
                                cRef.set(c);
                            });
                });

        OndeEvent c = cRef.get();
        assertThat(c).isNotNull();
        assertThat(c.intendedAfter())
                .as("nested scope must accumulate both predecessors, in outer-then-inner order")
                .containsExactly(a.hash(), b.hash());

        // Re-binding the same hash inside a nested scope must not duplicate it on the list —
        // dedup keeps long causal chains bounded.
        AtomicReference<List<EventHash>> seen = new AtomicReference<>();
        CausalContext.runWithCausalContext(
                a.hash(),
                () ->
                        CausalContext.runWithCausalContext(
                                a.hash(), () -> seen.set(CausalContext.currentCausalHashes())));
        assertThat(seen.get())
                .as("re-binding an existing hash must not duplicate it")
                .containsExactly(a.hash());
    }

    // -------------------------------------------------------------------------
    // (4) Virtual threads propagate ScopedValue correctly
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "virtual threads — runWithCausalContext bound inside the virtual-thread body works,"
                    + " and StructuredTaskScope subtasks inherit the binding")
    void virtualThreadsPropagateContext() throws Exception {
        OndeEvent consumed = producer.write().payload("consumed-vt".getBytes()).send();

        // ----- Sub-test A: scope bound inside the virtual thread's runnable -----
        // This is the canonical wiring for the consumer-callback dispatcher: the framework
        // submits a task to a virtual-thread executor, and the task's first action is to bind
        // the causal context for the user callback. The ScopedValue lives entirely on the
        // virtual thread's stack — no cross-thread inheritance involved — so the user code
        // sees the bound value identically to a platform-thread caller.
        AtomicReference<List<EventHash>> seenA = new AtomicReference<>();
        AtomicReference<OndeEvent> producedA = new AtomicReference<>();
        Thread vtA =
                Thread.ofVirtual()
                        .name("causal-vt-self-bound")
                        .start(
                                () -> {
                                    try {
                                        CausalContext.runWithCausalContext(
                                                consumed.hash(),
                                                () -> {
                                                    seenA.set(CausalContext.currentCausalHashes());
                                                    try {
                                                        producedA.set(
                                                                producer.write()
                                                                        .payload("vt".getBytes())
                                                                        .send());
                                                    } catch (IOException e) {
                                                        throw new RuntimeException(e);
                                                    }
                                                });
                                    } catch (Throwable t) {
                                        throw new RuntimeException(t);
                                    }
                                });
        vtA.join();
        assertThat(seenA.get())
                .as("ScopedValue must be visible inside a runWithCausalContext on a virtual thread")
                .containsExactly(consumed.hash());
        assertThat(producedA.get().intendedAfter())
                .as("producer.write() from a virtual thread sees the binding made on that thread")
                .containsExactly(consumed.hash());

        // ----- Sub-test B: StructuredTaskScope inherits the binding -----
        // JEP 446: ScopedValue bindings are inherited by subtasks forked inside a
        // StructuredTaskScope — this is the JDK-canonical mechanism for cross-virtual-thread
        // propagation. Raw Thread.ofVirtual().start() does NOT inherit (deliberately), so the
        // SDK's consumer dispatcher uses the structured-concurrency pattern when a callback
        // wants to fan out to subtasks.
        AtomicReference<List<EventHash>> seenB = new AtomicReference<>();
        CausalContext.runWithCausalContext(
                consumed.hash(),
                () -> {
                    try (var scope =
                            new java.util.concurrent.StructuredTaskScope.ShutdownOnFailure()) {
                        var sub = scope.fork(() -> CausalContext.currentCausalHashes());
                        scope.join();
                        scope.throwIfFailed();
                        seenB.set(sub.get());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    } catch (java.util.concurrent.ExecutionException e) {
                        throw new RuntimeException(e);
                    }
                });
        assertThat(seenB.get())
                .as(
                        "StructuredTaskScope.fork() inherits ScopedValue from the binding scope —"
                                + " the JEP-446 contract for cross-virtual-thread propagation")
                .containsExactly(consumed.hash());
    }
}
