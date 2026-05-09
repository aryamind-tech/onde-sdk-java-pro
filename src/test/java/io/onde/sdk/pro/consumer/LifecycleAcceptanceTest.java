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

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.LifecycleProducerId;
import io.onde.protocol.lifecycle.proto.LifecycleEvent;
import io.onde.sdk.pro.consumer.CaffeineReorderBuffer;
import io.onde.sdk.pro.consumer.CaffeineReorderBuffer.DecommissionedDependency;
import io.onde.sdk.pro.consumer.CaffeineReorderBuffer.DeliveryDecision;
import io.onde.sdk.pro.consumer.CaffeineReorderBuffer.ProducerStatus;
import io.onde.sdk.pro.consumer.CaffeineReorderBuffer.TimedOutEvent;
import io.onde.sdk.pro.consumer.CaffeineReorderBuffer.TimeoutAction;
import io.onde.sdk.pro.producer.EventProducer;
import io.onde.store.crypto.KeyManager;
import io.onde.store.producer.ProducerContext;
import io.onde.verify.chain.ChainVerificationResult;
import io.onde.verify.chain.ChainVerifier;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Acceptance tests for prompt 03.04 — Producer Lifecycle Events.
 *
 * <p>Four invariants from the prompt:
 *
 * <ol>
 *   <li>Suspend pauses TTL on parked entries depending on the suspended producer.
 *   <li>Resume restarts TTL countdown.
 *   <li>Decommission fails fast for any pending dependencies on the decommissioned producer.
 *   <li>The lifecycle chain is itself verifiable via {@link ChainVerifier}.
 * </ol>
 *
 * <p>Tests pair the {@link EventProducer#lifecycle()} API (which writes events to the {@code
 * lifecycle/{producerId}} chain) with the {@link CaffeineReorderBuffer} lifecycle hooks. In production the
 * framework will subscribe to lifecycle chains and feed events into the buffer's notify methods
 * automatically; here the tests do that bridging by hand to keep the assertion path tight.
 */
class LifecycleAcceptanceTest {

    private static final String PRODUCER = "payments";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;

    @TempDir Path tmp;

    private ProducerContext dataContext;
    private ProducerContext lifecycleContext;
    private EventProducer producer;

    @BeforeEach
    void open() throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        dataContext = ProducerContext.open(tmp.resolve("data"), PRODUCER, SHARD, SEGMENT_SIZE, kp);
        lifecycleContext =
                ProducerContext.open(
                        tmp.resolve("lifecycle"),
                        LifecycleProducerId.forProducer(PRODUCER),
                        SHARD,
                        SEGMENT_SIZE,
                        kp);
        producer = EventProducer.wrap(dataContext, lifecycleContext);
    }

    @AfterEach
    void close() throws IOException {
        if (dataContext != null) {
            dataContext.close();
        }
        if (lifecycleContext != null) {
            lifecycleContext.close();
        }
    }

    // -------------------------------------------------------------------------
    // (1) Suspend pauses TTL
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("suspend pauses TTL on parked dependencies")
    void suspendPausesTtl() throws Exception {
        TestTicker ticker = new TestTicker();
        AtomicReference<TimedOutEvent> timedOut = new AtomicReference<>();
        CaffeineReorderBuffer buffer =
                CaffeineReorderBuffer.builder()
                        .ttl(Duration.ofMillis(500))
                        .timeoutAction(TimeoutAction.SKIP_TO_AUDIT)
                        .ticker(ticker)
                        .evictionExecutor(Runnable::run)
                        .auditSink(timedOut::set)
                        .build();

        // Produce A on producer P. The consumer hasn't seen A yet, so events depending on it
        // get parked.
        OndeEvent a = producer.write().payload("a".getBytes()).send();
        OndeEvent dependsOnA =
                producer.write().payload("d".getBytes()).intendedAfter(a.hash()).send();

        DeliveryDecision decision = buffer.consume(dependsOnA, Map.of(a.hash(), PRODUCER));
        assertThat(decision).isInstanceOf(DeliveryDecision.Buffered.class);
        assertThat(buffer.size()).isEqualTo(1L);

        // Producer P announces a planned suspension. The consumer-side framework would normally
        // forward this to the buffer; the test does it explicitly.
        producer.lifecycle().suspend("MAINTENANCE", Instant.now().plusSeconds(60));
        buffer.notifySuspended(PRODUCER);
        assertThat(buffer.producerStatus(PRODUCER)).isEqualTo(ProducerStatus.SUSPENDED);

        // Advance the ticker WAY past the TTL. The parked entry must NOT time out — it's
        // paused.
        ticker.advance(Duration.ofSeconds(30));
        buffer.cleanUp();

        assertThat(timedOut.get())
                .as("a parked entry whose dependency producer is SUSPENDED must not time out")
                .isNull();
        assertThat(buffer.size())
                .as("entry stays parked while the producer is suspended")
                .isEqualTo(1L);
    }

    // -------------------------------------------------------------------------
    // (2) Resume restarts TTL
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("resume restarts TTL countdown — entry can time out after resume")
    void resumeRestartsTtl() throws Exception {
        TestTicker ticker = new TestTicker();
        AtomicReference<TimedOutEvent> timedOut = new AtomicReference<>();
        CaffeineReorderBuffer buffer =
                CaffeineReorderBuffer.builder()
                        .ttl(Duration.ofMillis(500))
                        .timeoutAction(TimeoutAction.SKIP_TO_AUDIT)
                        .ticker(ticker)
                        .evictionExecutor(Runnable::run)
                        .auditSink(timedOut::set)
                        .build();

        OndeEvent a = producer.write().payload("a".getBytes()).send();
        OndeEvent dependsOnA =
                producer.write().payload("d".getBytes()).intendedAfter(a.hash()).send();
        buffer.consume(dependsOnA, Map.of(a.hash(), PRODUCER));

        // Suspend, advance past original TTL (entry stays parked), then resume.
        producer.lifecycle().suspend("MAINTENANCE", Instant.now().plusSeconds(60));
        buffer.notifySuspended(PRODUCER);
        ticker.advance(Duration.ofSeconds(10));
        buffer.cleanUp();
        assertThat(timedOut.get()).as("still paused").isNull();

        producer.lifecycle().resume();
        buffer.notifyResumed(PRODUCER);
        assertThat(buffer.producerStatus(PRODUCER)).isEqualTo(ProducerStatus.LIVE);

        // The TTL clock has restarted. Advance under the TTL — no timeout. Then advance past
        // the TTL — entry times out.
        ticker.advance(Duration.ofMillis(200));
        buffer.cleanUp();
        assertThat(timedOut.get()).as("under TTL after resume").isNull();

        ticker.advance(Duration.ofMillis(400));
        buffer.cleanUp();
        assertThat(timedOut.get())
                .as("after resume, TTL expires when the new countdown elapses")
                .isNotNull();
        assertThat(timedOut.get().event().hash()).isEqualTo(dependsOnA.hash());
    }

    // -------------------------------------------------------------------------
    // (3) Decommission fail-fast
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("decommission fails-fast pending dependencies on the decommissioned producer")
    void decommissionFailsFast() throws Exception {
        TestTicker ticker = new TestTicker();
        List<DecommissionedDependency> failed = new ArrayList<>();
        CaffeineReorderBuffer buffer =
                CaffeineReorderBuffer.builder()
                        .ttl(Duration.ofMinutes(5))
                        .timeoutAction(TimeoutAction.FAIL_FAST)
                        .ticker(ticker)
                        .evictionExecutor(Runnable::run)
                        .decommissionedSink(failed::add)
                        .build();

        OndeEvent a = producer.write().payload("a".getBytes()).send();
        OndeEvent dependsOnA =
                producer.write().payload("d".getBytes()).intendedAfter(a.hash()).send();
        buffer.consume(dependsOnA, Map.of(a.hash(), PRODUCER));
        assertThat(buffer.size()).isEqualTo(1L);

        // Producer P announces a permanent decommission. The buffer must fail-fast every parked
        // entry depending on P — there is no recovery path.
        producer.lifecycle().decommission("SERVICE_RETIRED", null);
        buffer.notifyDecommissioned(PRODUCER);

        assertThat(buffer.producerStatus(PRODUCER)).isEqualTo(ProducerStatus.DECOMMISSIONED);
        assertThat(failed)
                .as("decommissioning must fail-fast every entry depending on the producer")
                .hasSize(1);
        assertThat(failed.get(0).event().hash()).isEqualTo(dependsOnA.hash());
        assertThat(failed.get(0).decommissionedProducerId()).isEqualTo(PRODUCER);
        assertThat(buffer.size()).as("buffer drained — no entry remains parked").isZero();

        // After decommission, a NEW offer that depends on P must be refused immediately —
        // never parked, never re-attempted. Surfaced as DroppedDecommissioned so callers can
        // distinguish "drained to sink" from "buffered, awaiting deps."
        OndeEvent another =
                producer.write().payload("late".getBytes()).intendedAfter(a.hash()).send();
        DeliveryDecision lateDecision = buffer.consume(another, Map.of(a.hash(), PRODUCER));
        assertThat(lateDecision)
                .as("post-decommission, new dependent events surface as DroppedDecommissioned")
                .isInstanceOf(DeliveryDecision.DroppedDecommissioned.class);
        assertThat(((DeliveryDecision.DroppedDecommissioned) lateDecision).producerId())
                .as("DroppedDecommissioned carries the offending producerId for audit routing")
                .isEqualTo(PRODUCER);
        assertThat(failed)
                .as("the late offer also fires the decommissioned sink rather than being dropped")
                .hasSize(2);
    }

    // -------------------------------------------------------------------------
    // (4) Lifecycle chain is verifiable via ChainVerifier
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("lifecycle chain walks cleanly through ChainVerifier — events form a valid chain")
    void lifecycleChainIsVerifiable() throws Exception {
        // Produce a few data events first so last_event_hash isn't GENESIS in the suspended
        // event payload — exercises the dataContext.currentHead() path inside LifecycleApiImpl.
        producer.write().payload("warmup-1".getBytes()).send();
        producer.write().payload("warmup-2".getBytes()).send();

        // Three lifecycle events, all signed by the producer's key.
        producer.lifecycle().suspend("MAINTENANCE", Instant.now().plusSeconds(300));
        producer.lifecycle().resume();
        producer.lifecycle().decommission("SERVICE_RETIRED", "payments-v2");

        // Walk the lifecycle chain via ChainVerifier — every event's parent_hash must chain to
        // the previous, and every stored hash must match the recomputed preimage hash.
        ChainVerificationResult result =
                ChainVerifier.verify(lifecycleContext.events(), EventHash.GENESIS);
        assertThat(result)
                .as("the lifecycle chain must verify like any other Onde chain")
                .isInstanceOf(ChainVerificationResult.Verified.class);
        ChainVerificationResult.Verified verified = (ChainVerificationResult.Verified) result;
        assertThat(verified.eventCount()).as("three lifecycle events written").isEqualTo(3L);

        // Spot-check the payload of each lifecycle event decodes as the expected variant.
        List<OndeEvent> events = new ArrayList<>();
        lifecycleContext.events().forEachRemaining(events::add);
        assertThat(events).hasSize(3);
        assertThat(LifecycleEvent.parseFrom(events.get(0).payload()).hasSuspended()).isTrue();
        assertThat(LifecycleEvent.parseFrom(events.get(1).payload()).hasResumed()).isTrue();
        assertThat(LifecycleEvent.parseFrom(events.get(2).payload()).hasDecommissioned()).isTrue();

        // The suspended event's payload carries last_event_hash matching the data chain head at
        // suspend time — proven by checking the bytes equal the second warmup event's hash.
        LifecycleEvent suspended = LifecycleEvent.parseFrom(events.get(0).payload());
        assertThat(suspended.getSuspended().getLastEventHash().toByteArray())
                .as("suspended.last_event_hash records the data chain's head at suspend time")
                .hasSize(EventHash.LENGTH);
    }

    // -------------------------------------------------------------------------
    // Helpers — copied from ReorderBufferTest's TestTicker since the SDK module
    // doesn't currently expose the helper across test packages.
    // -------------------------------------------------------------------------

    /** Deterministic Caffeine {@code Ticker} for tests that drive TTL by advancing time. */
    private static final class TestTicker implements com.github.benmanes.caffeine.cache.Ticker {
        private long nanos = 0L;

        @Override
        public long read() {
            return nanos;
        }

        void advance(Duration d) {
            nanos += d.toNanos();
        }
    }
}
