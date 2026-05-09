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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class AnomalyEmittingEvictionPolicyTest {

    /**
     * D44.2 — TTL-expired event MUST be delivered with anomaly, NOT dropped silently. Anomaly
     * emission and DELIVER_WITH_ANOMALY are the v0.1.0 contract; dropping is silent data loss.
     */
    @Test
    void timeoutDeliversWithAnomaly() {
        AtomicReference<OndeEvent> emittedEvent = new AtomicReference<>();
        AtomicReference<List<byte[]>> emittedMissing = new AtomicReference<>();
        AnomalyEmitter recorder =
                (event, missing) -> {
                    emittedEvent.set(event);
                    emittedMissing.set(new ArrayList<>(missing));
                };
        AnomalyEmittingEvictionPolicy policy = new AnomalyEmittingEvictionPolicy(recorder);

        byte[] predHash = new byte[32];
        java.util.Arrays.fill(predHash, (byte) 0x42);
        OndeEvent ev = sampleEvent(List.of(new EventHash(predHash)));

        EvictionResult result = policy.onTimeout(ev);

        assertThat(result.deliveredWithAnomaly()).containsExactly(ev);
        assertThat(result.deliveredSilent()).isEmpty();
        assertThat(result.dropped()).isZero();
        assertThat(emittedEvent.get())
                .as("anomaly emitter must have received the original event")
                .isSameAs(ev);
        assertThat(emittedMissing.get())
                .as("emitter receives the event's intended_after as missing predecessors")
                .hasSize(1);
        assertThat(emittedMissing.get().get(0)).containsExactly(predHash);
    }

    @Test
    void noOpEmitterDoesNotSwallowDeliveryDecision() {
        AnomalyEmittingEvictionPolicy policy = AnomalyEmittingEvictionPolicy.withNoOpEmitter();
        OndeEvent ev = sampleEvent(List.of());

        EvictionResult result = policy.onTimeout(ev);

        // No predecessors declared, but the policy still delivers — the contract is "deliver
        // with anomaly on TTL expiry", regardless of whether the missing-predecessor set is
        // technically empty (a timeout with empty intended_after is a degenerate case).
        assertThat(result.deliveredWithAnomaly()).containsExactly(ev);
        assertThat(result.dropped()).isZero();
    }

    /**
     * EvictionResult factories produce single-event summaries with the right counts.
     */
    @Test
    void evictionResultFactoriesProduceCorrectCounts() {
        OndeEvent ev = sampleEvent(List.of());

        EvictionResult anomaly = EvictionResult.anomalyDelivered(ev);
        assertThat(anomaly.total()).isEqualTo(1);
        assertThat(anomaly.deliveredWithAnomaly()).containsExactly(ev);

        EvictionResult silent = EvictionResult.silentDelivered(ev);
        assertThat(silent.total()).isEqualTo(1);
        assertThat(silent.deliveredSilent()).containsExactly(ev);

        EvictionResult drop = EvictionResult.drop();
        assertThat(drop.total()).isEqualTo(1);
        assertThat(drop.dropped()).isEqualTo(1);

        EvictionResult empty = EvictionResult.empty();
        assertThat(empty.total()).isZero();
    }

    /**
     * D44.2 — interface contract: separation of concerns. A custom {@link BufferEvictionPolicy}
     * can return any of the three {@link EvictionAction} outcomes; the buffer doesn't care which.
     * This test wires a synthetic policy returning {@link EvictionResult#drop()} to verify the
     * contract is open to non-default behaviours.
     */
    @Test
    void bufferEvictionPolicyContractAcceptsCustomImplementations() {
        BufferEvictionPolicy customDrop = event -> EvictionResult.drop();
        OndeEvent ev = sampleEvent(List.of());

        EvictionResult result = customDrop.onTimeout(ev);

        assertThat(result.dropped()).isEqualTo(1);
        assertThat(result.deliveredWithAnomaly()).isEmpty();
        assertThat(result.deliveredSilent()).isEmpty();
    }

    private static OndeEvent sampleEvent(List<EventHash> intendedAfter) {
        byte[] hash = new byte[32];
        java.util.Arrays.fill(hash, (byte) 0xAB);
        return new OndeEvent(
                new EventHash(hash),
                EventHash.GENESIS,
                /* hlc= */ 1L,
                new byte[32],
                new byte[32],
                "payload".getBytes(),
                new byte[64],
                intendedAfter);
    }
}
