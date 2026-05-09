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
import java.util.Collection;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Contract tests for the {@link ReorderBuffer} interface (D44.2 / 09.08). The rich {@code
 * consume / onDependencyDelivered} API is covered by {@link CaffeineReorderBufferTest}; this
 * suite drives the simpler 4-method interface to confirm the {@link CaffeineReorderBuffer}
 * implementation honours the contract via its delegate calls.
 */
class ReorderBufferInterfaceTest {

    @Test
    void addParksEventWaitingOnPredecessor() {
        ReorderBuffer buffer = CaffeineReorderBuffer.builder().build();

        byte[] predHash = repeated((byte) 0x11);
        OndeEvent waiter = eventWithIntendedAfter(repeated((byte) 0xAA), List.of(predHash));

        buffer.add(waiter);

        assertThat(buffer.pendingCount())
                .as("event with unmet predecessor must park in the buffer")
                .isEqualTo(1);
    }

    @Test
    void drainReleasesEventsWhenPredecessorArrives() {
        ReorderBuffer buffer = CaffeineReorderBuffer.builder().build();
        byte[] predHash = repeated((byte) 0x33);
        OndeEvent waiter = eventWithIntendedAfter(repeated((byte) 0xBB), List.of(predHash));

        buffer.add(waiter);
        Collection<OndeEvent> released = buffer.drain(predHash);

        assertThat(released).containsExactly(waiter);
        assertThat(buffer.pendingCount())
                .as("after release the buffer is empty")
                .isZero();
    }

    @Test
    void drainOnUnknownHashReturnsEmpty() {
        ReorderBuffer buffer = CaffeineReorderBuffer.builder().build();

        Collection<OndeEvent> released = buffer.drain(repeated((byte) 0x00));

        assertThat(released).isEmpty();
    }

    @Test
    void evictExpiredOnEmptyBufferReturnsEmptyResult() {
        ReorderBuffer buffer = CaffeineReorderBuffer.builder().build();

        EvictionResult result = buffer.evictExpired();

        assertThat(result.total()).isZero();
    }

    @Test
    void pendingCountTracksAddDrainCycle() {
        ReorderBuffer buffer = CaffeineReorderBuffer.builder().build();
        byte[] pred1 = repeated((byte) 0x10);
        byte[] pred2 = repeated((byte) 0x20);
        OndeEvent a = eventWithIntendedAfter(repeated((byte) 0xA1), List.of(pred1));
        OndeEvent b = eventWithIntendedAfter(repeated((byte) 0xA2), List.of(pred2));

        buffer.add(a);
        assertThat(buffer.pendingCount()).isEqualTo(1);

        buffer.add(b);
        assertThat(buffer.pendingCount()).isEqualTo(2);

        buffer.drain(pred1);
        assertThat(buffer.pendingCount()).isEqualTo(1);

        buffer.drain(pred2);
        assertThat(buffer.pendingCount()).isZero();
    }

    /**
     * The convenience overload {@link ReorderBuffer#drain(EventHash)} forwards to the byte[]
     * variant — same release semantics.
     */
    @Test
    void drainEventHashOverloadDelegatesToByteArray() {
        ReorderBuffer buffer = CaffeineReorderBuffer.builder().build();
        byte[] predHash = repeated((byte) 0x77);
        OndeEvent waiter = eventWithIntendedAfter(repeated((byte) 0xCC), List.of(predHash));
        buffer.add(waiter);

        Collection<OndeEvent> released = buffer.drain(new EventHash(predHash));

        assertThat(released).containsExactly(waiter);
    }

    private static OndeEvent eventWithIntendedAfter(byte[] hash, List<byte[]> predecessorHashes) {
        java.util.List<EventHash> intendedAfter = new java.util.ArrayList<>();
        for (byte[] p : predecessorHashes) {
            intendedAfter.add(new EventHash(p));
        }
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

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        java.util.Arrays.fill(out, b);
        return out;
    }
}
