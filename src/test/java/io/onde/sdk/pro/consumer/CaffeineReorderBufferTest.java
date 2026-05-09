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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.benmanes.caffeine.cache.Ticker;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.pro.consumer.CaffeineReorderBuffer.DeliveryDecision;
import io.onde.sdk.pro.consumer.CaffeineReorderBuffer.TimedOutEvent;
import io.onde.sdk.pro.consumer.CaffeineReorderBuffer.TimeoutAction;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Acceptance tests for prompt 03.02 — {@link CaffeineReorderBuffer}. Drives the five scenarios from the
 * prompt:
 *
 * <ol>
 *   <li>In-order delivery — nothing buffered.
 *   <li>Out-of-order single dependency — B arrives before A, B is buffered, then released after A.
 *   <li>Multi-dependency partial satisfaction — buffered until the last dep arrives.
 *   <li>TTL expiry under {@code FAIL_FAST} — {@link CausalTimeoutException} raised via the sink.
 *   <li>TTL expiry under {@code SKIP_TO_AUDIT} — event surfaced via the audit sink.
 * </ol>
 *
 * Events are constructed directly as {@link OndeEvent} records with synthetic 32-byte fingerprints
 * so the tests run with no producer / chain wiring — the unit under test is the buffer's ordering
 * and TTL logic, not event genesis.
 */
class CaffeineReorderBufferTest {

    // -------------------------------------------------------------------------
    // (1) In-order delivery — nothing buffered
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("in-order delivery — events with satisfied predecessors deliver immediately")
    void inOrderDelivery() {
        CaffeineReorderBuffer buffer = CaffeineReorderBuffer.builder().build();

        OndeEvent a = event("a", List.of());
        OndeEvent b = event("b", List.of(a.hash()));

        DeliveryDecision dA = buffer.consume(a);
        assertThat(dA).isInstanceOf(DeliveryDecision.DeliverNow.class);
        buffer.onDependencyDelivered(a.hash());

        DeliveryDecision dB = buffer.consume(b);
        assertThat(dB)
                .as("b's predecessor a was already delivered, so b can be delivered immediately")
                .isInstanceOf(DeliveryDecision.DeliverNow.class);

        assertThat(buffer.size()).as("nothing should be buffered on the in-order path").isZero();
    }

    // -------------------------------------------------------------------------
    // (2) Out-of-order single dependency
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("out-of-order — B arrives first, B buffered, A arrives, B released")
    void outOfOrderSingleDep() {
        CaffeineReorderBuffer buffer = CaffeineReorderBuffer.builder().build();

        OndeEvent a = event("a", List.of());
        OndeEvent b = event("b", List.of(a.hash()));

        // B shows up first — its declared predecessor A has not been delivered yet.
        DeliveryDecision dB = buffer.consume(b);
        assertThat(dB).isInstanceOf(DeliveryDecision.Buffered.class);
        assertThat(((DeliveryDecision.Buffered) dB).missingDependencies())
                .containsExactly(a.hash());
        assertThat(buffer.size()).isEqualTo(1L);

        // A arrives next — it has no predecessors itself, so it's delivered immediately.
        DeliveryDecision dA = buffer.consume(a);
        assertThat(dA).isInstanceOf(DeliveryDecision.DeliverNow.class);

        // The caller delivers A and notifies the buffer. B becomes ready.
        List<OndeEvent> released = buffer.onDependencyDelivered(a.hash());
        assertThat(released)
                .as("releasing A's hash must surface B as newly ready")
                .containsExactly(b);
        assertThat(buffer.size()).as("B is gone from the buffer once released").isZero();
    }

    // -------------------------------------------------------------------------
    // (3) Multi-dependency partial satisfaction — still buffered
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("multi-dep — partial satisfaction keeps the event buffered until the last dep")
    void multiDependencyPartialSatisfaction() {
        CaffeineReorderBuffer buffer = CaffeineReorderBuffer.builder().build();

        OndeEvent a = event("a", List.of());
        OndeEvent b = event("b", List.of());
        OndeEvent c = event("c", List.of(a.hash(), b.hash()));

        DeliveryDecision dC = buffer.consume(c);
        assertThat(dC).isInstanceOf(DeliveryDecision.Buffered.class);
        assertThat(((DeliveryDecision.Buffered) dC).missingDependencies())
                .containsExactlyInAnyOrder(a.hash(), b.hash());

        // First predecessor lands. C still owes a dep — must not surface yet.
        List<OndeEvent> afterA = buffer.onDependencyDelivered(a.hash());
        assertThat(afterA).as("partial satisfaction must NOT release the buffered event").isEmpty();
        assertThat(buffer.size()).as("C remains buffered with one dep outstanding").isEqualTo(1L);

        // Second predecessor lands — C is now ready.
        List<OndeEvent> afterB = buffer.onDependencyDelivered(b.hash());
        assertThat(afterB).containsExactly(c);
        assertThat(buffer.size()).isZero();
    }

    // -------------------------------------------------------------------------
    // (4) TTL expiry under FAIL_FAST
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("TTL expiry FAIL_FAST — surfaces CausalTimeoutException via the failure sink")
    void ttlExpiryFailFast() {
        TestTicker ticker = new TestTicker();
        AtomicReference<CausalTimeoutException> captured = new AtomicReference<>();

        CaffeineReorderBuffer buffer =
                CaffeineReorderBuffer.builder()
                        .ttl(Duration.ofSeconds(30))
                        .timeoutAction(TimeoutAction.FAIL_FAST)
                        .ticker(ticker)
                        .evictionExecutor(Runnable::run)
                        .failureSink(captured::set)
                        .build();

        OndeEvent a = event("a", List.of());
        OndeEvent b = event("b", List.of(a.hash()));

        // B is buffered awaiting A — A never arrives.
        buffer.consume(b);
        assertThat(buffer.size()).isEqualTo(1L);

        // Walk the ticker past the TTL and force Caffeine to evaluate evictions.
        ticker.advance(Duration.ofSeconds(31));
        buffer.cleanUp();

        assertThat(captured.get())
                .as("FAIL_FAST must raise a CausalTimeoutException via the configured sink")
                .isNotNull();
        assertThat(captured.get().event()).isEqualTo(b);
        assertThat(captured.get().missingDependencies()).containsExactly(a.hash());
        assertThat(captured.get().ttl()).isEqualTo(Duration.ofSeconds(30));
        assertThat(buffer.size()).as("expired entry is gone from the buffer").isZero();
    }

    // -------------------------------------------------------------------------
    // (5) TTL expiry under SKIP_TO_AUDIT
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("TTL expiry SKIP_TO_AUDIT — event surfaced via the audit sink with warning")
    void ttlExpirySkipToAudit() {
        TestTicker ticker = new TestTicker();
        AtomicReference<TimedOutEvent> captured = new AtomicReference<>();

        CaffeineReorderBuffer buffer =
                CaffeineReorderBuffer.builder()
                        .ttl(Duration.ofMillis(500))
                        .timeoutAction(TimeoutAction.SKIP_TO_AUDIT)
                        .ticker(ticker)
                        .evictionExecutor(Runnable::run)
                        .auditSink(captured::set)
                        .build();

        OndeEvent a = event("a", List.of());
        OndeEvent b = event("b", List.of(a.hash()));

        buffer.consume(b);
        assertThat(buffer.size()).isEqualTo(1L);

        ticker.advance(Duration.ofSeconds(1));
        buffer.cleanUp();

        assertThat(captured.get())
                .as("SKIP_TO_AUDIT must deliver the timed-out event to the audit sink")
                .isNotNull();
        assertThat(captured.get().event()).isEqualTo(b);
        assertThat(captured.get().missingDependencies()).containsExactly(a.hash());
        assertThat(buffer.size()).isZero();
    }

    // -------------------------------------------------------------------------
    // (6) Audit-fix coverage — DroppedDecommissioned, paused-cap, race fix, ttl validation
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "consume() returns DroppedDecommissioned when a predecessor producer is already"
                    + " decommissioned (audit fix 1.2 / 3.4 / 6.1)")
    void consumeReturnsDroppedDecommissionedOnDecommissionedProducer() {
        java.util.List<CaffeineReorderBuffer.DecommissionedDependency> drained =
                new java.util.ArrayList<>();
        CaffeineReorderBuffer buffer =
                CaffeineReorderBuffer.builder()
                        .timeoutAction(CaffeineReorderBuffer.TimeoutAction.SKIP_TO_AUDIT)
                        .decommissionedSink(drained::add)
                        .build();

        OndeEvent dep = event("dep", List.of());
        OndeEvent waiter = event("wait", List.of(dep.hash()));
        String producerId = "P-decommissioned";

        // Decommission BEFORE the dependent event is offered.
        buffer.notifyDecommissioned(producerId);

        DeliveryDecision decision =
                buffer.consume(waiter, java.util.Map.of(dep.hash(), producerId));

        assertThat(decision)
                .as(
                        "audit fix: consume() must return DroppedDecommissioned when predecessor's"
                                + " producer is already decommissioned — NOT a misleading Buffered")
                .isInstanceOf(CaffeineReorderBuffer.DeliveryDecision.DroppedDecommissioned.class);
        CaffeineReorderBuffer.DeliveryDecision.DroppedDecommissioned dropped =
                (CaffeineReorderBuffer.DeliveryDecision.DroppedDecommissioned) decision;
        assertThat(dropped.event()).isEqualTo(waiter);
        assertThat(dropped.producerId()).isEqualTo(producerId);

        assertThat(drained)
                .as("the decommissioned sink must also fire so audit / DLQ pipelines see the event")
                .hasSize(1);
        assertThat(drained.get(0).event()).isEqualTo(waiter);
        assertThat(drained.get(0).decommissionedProducerId()).isEqualTo(producerId);

        assertThat(buffer.size())
                .as("DroppedDecommissioned must NOT park the entry — it's terminal")
                .isZero();
    }

    @Test
    @DisplayName("paused map respects maxPausedEntries — overflow surfaces via decommissionedSink")
    void pausedMapRespectsMaxEntries() {
        int cap = 3;
        java.util.List<CaffeineReorderBuffer.DecommissionedDependency> drained =
                new java.util.ArrayList<>();
        CaffeineReorderBuffer buffer =
                CaffeineReorderBuffer.builder()
                        .timeoutAction(CaffeineReorderBuffer.TimeoutAction.SKIP_TO_AUDIT)
                        .maxPausedEntries(cap)
                        .decommissionedSink(drained::add)
                        .build();

        String producerId = "P-suspended";
        // Suspend the producer BEFORE offering events so each consume immediately tries to pause.
        buffer.notifySuspended(producerId);

        // First `cap` events fit in paused.
        for (int i = 0; i < cap; i++) {
            OndeEvent dep = event("dep-" + i, List.of());
            OndeEvent waiter = event("wait-" + i, List.of(dep.hash()));
            DeliveryDecision decision =
                    buffer.consume(waiter, java.util.Map.of(dep.hash(), producerId));
            assertThat(decision).isInstanceOf(CaffeineReorderBuffer.DeliveryDecision.Buffered.class);
        }
        assertThat(buffer.size())
                .as("first " + cap + " entries must be parked in the paused map")
                .isEqualTo((long) cap);
        assertThat(drained).as("no overflow yet").isEmpty();

        // The (cap+1)th event overflows — surfaces via decommissionedSink with the overflow
        // sentinel producerId, NOT parked.
        OndeEvent depOverflow = event("dep-overflow", List.of());
        OndeEvent waiterOverflow = event("wait-overflow", List.of(depOverflow.hash()));
        DeliveryDecision overflowDecision =
                buffer.consume(waiterOverflow, java.util.Map.of(depOverflow.hash(), producerId));
        assertThat(overflowDecision).isInstanceOf(CaffeineReorderBuffer.DeliveryDecision.Buffered.class);

        assertThat(drained)
                .as("overflow must surface via decommissionedSink with the paused-overflow flag")
                .hasSize(1);
        assertThat(drained.get(0).event()).isEqualTo(waiterOverflow);
        assertThat(drained.get(0).decommissionedProducerId()).isEqualTo("paused-overflow");
        assertThat(buffer.size())
                .as("overflow entry must NOT inflate the paused map past the cap")
                .isEqualTo((long) cap);
    }

    @Test
    @DisplayName(
            "consume() and notifyResumed() are linearizable under contention — no entry stranded"
                    + " in paused after resume completes (audit fix 6.2)")
    void consumeAndNotifyResumedAreLinearizable() throws Exception {
        // The fix is the lifecycleLock around the post-put suspension check inside consume().
        // The hazard: if notifyResumed runs between consume's "saw SUSPENDED" check and its
        // pauseEntry call, the entry gets stranded in paused while the producer is LIVE.
        //
        // Stress-test the (now-fixed) interleaving with many trials. The invariant we check is
        // that AFTER both threads complete, advancing the ticker past the TTL evicts the entry.
        // A stranded entry would stay in paused (TTL frozen) and never time out.
        final int trials = 100;
        for (int trial = 0; trial < trials; trial++) {
            TestTicker ticker = new TestTicker();
            java.util.concurrent.atomic.AtomicReference<TimedOutEvent> timedOut =
                    new java.util.concurrent.atomic.AtomicReference<>();
            CaffeineReorderBuffer buffer =
                    CaffeineReorderBuffer.builder()
                            .ttl(Duration.ofMillis(100))
                            .timeoutAction(CaffeineReorderBuffer.TimeoutAction.SKIP_TO_AUDIT)
                            .ticker(ticker)
                            .evictionExecutor(Runnable::run)
                            .auditSink(timedOut::set)
                            .build();

            String producerId = "P-trial-" + trial;
            OndeEvent dep = event("dep-" + trial, List.of());
            OndeEvent waiter = event("wait-" + trial, List.of(dep.hash()));
            java.util.Map<EventHash, String> deps = java.util.Map.of(dep.hash(), producerId);

            buffer.notifySuspended(producerId);

            java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
            java.util.concurrent.CountDownLatch done = new java.util.concurrent.CountDownLatch(2);
            Thread t1 =
                    Thread.ofPlatform()
                            .start(
                                    () -> {
                                        try {
                                            start.await();
                                            buffer.consume(waiter, deps);
                                        } catch (InterruptedException ie) {
                                            Thread.currentThread().interrupt();
                                        } finally {
                                            done.countDown();
                                        }
                                    });
            Thread t2 =
                    Thread.ofPlatform()
                            .start(
                                    () -> {
                                        try {
                                            start.await();
                                            buffer.notifyResumed(producerId);
                                        } catch (InterruptedException ie) {
                                            Thread.currentThread().interrupt();
                                        } finally {
                                            done.countDown();
                                        }
                                    });
            start.countDown();
            done.await(2, java.util.concurrent.TimeUnit.SECONDS);
            t1.join(2_000);
            t2.join(2_000);

            assertThat(buffer.producerStatus(producerId))
                    .as("trial " + trial + ": producer must be LIVE after notifyResumed completes")
                    .isEqualTo(CaffeineReorderBuffer.ProducerStatus.LIVE);

            // Critical invariant: if the entry is anywhere, advancing the ticker must time it
            // out. The bug pre-fix would leave the entry stranded in `paused` (TTL frozen),
            // and the cleanUp would NOT fire the audit sink.
            ticker.advance(Duration.ofSeconds(1));
            buffer.cleanUp();

            // Entry either timed out (was in cache, TTL fired) or was never inserted (never
            // happened in this test — consume always succeeds). It must NOT be stranded in
            // paused — verified by size() == 0 after the advance + cleanUp.
            assertThat(buffer.size())
                    .as(
                            "trial "
                                    + trial
                                    + ": after resume + ticker advance, no entry may be stranded"
                                    + " (audit fix 6.2 — lifecycleLock on consume's pause path)")
                    .isZero();
        }
    }

    @Test
    @DisplayName("Builder.ttl() rejects zero and negative durations (audit fix 8.1)")
    void builderRejectsZeroOrNegativeTtl() {
        assertThatThrownBy(() -> CaffeineReorderBuffer.builder().ttl(Duration.ZERO))
                .as("zero TTL must be rejected at builder time, not on first eviction")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ttl must be positive");

        assertThatThrownBy(() -> CaffeineReorderBuffer.builder().ttl(Duration.ofSeconds(-1)))
                .as("negative TTL must be rejected at builder time")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ttl must be positive");

        // Sanity — a positive TTL still works.
        CaffeineReorderBuffer.Builder ok = CaffeineReorderBuffer.builder().ttl(Duration.ofMillis(1));
        assertThat(ok).isNotNull();
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /**
     * Build an {@link OndeEvent} with a deterministic hash derived from {@code label}, an empty
     * payload, and the supplied {@code intendedAfter}. The event is not chain-valid — parent hash,
     * signature, and HLC are placeholders — but the buffer only ever inspects {@code hash()} and
     * {@code intendedAfter()}, so the test is faithful where it matters.
     */
    private static OndeEvent event(String label, List<EventHash> intendedAfter) {
        return new OndeEvent(
                hashFromLabel(label),
                EventHash.GENESIS,
                /* hlc */ 0L,
                new byte[32],
                new byte[32],
                /* payload */ new byte[0],
                /* producerSignature */ new byte[0],
                List.copyOf(intendedAfter));
    }

    private static EventHash hashFromLabel(String label) {
        byte[] raw = new byte[EventHash.LENGTH];
        byte[] src = label.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        System.arraycopy(src, 0, raw, 0, Math.min(src.length, raw.length));
        return new EventHash(raw);
    }

    /**
     * Caffeine {@link Ticker} backed by an {@link AtomicLong} so tests can advance time
     * deterministically. Caffeine evaluates expirations lazily on the next access — pair {@link
     * #advance} with {@link CaffeineReorderBuffer#cleanUp()} to drive eviction synchronously.
     */
    private static final class TestTicker implements Ticker {
        private final AtomicLong nanos = new AtomicLong(0L);

        @Override
        public long read() {
            return nanos.get();
        }

        void advance(Duration d) {
            nanos.addAndGet(d.toNanos());
        }
    }
}
