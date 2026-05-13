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
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * F-STORE-QUERY-ERGONOMICS item 6 — verifies that
 * {@link ConsumerDispatcher#withExecutor(java.util.concurrent.Executor)} routes handler
 * invocations to the supplied executor (typically a virtual-thread executor).
 */
class ConsumerDispatcherWithExecutorTest {

    @Test
    void withVirtualThreadExecutorRunsHandlerOnVirtualThread() throws Exception {
        AtomicReference<Thread> handlerThread = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);

        ConsumerDispatcher d =
                ConsumerDispatcher.chain(
                                ev -> {
                                    handlerThread.set(Thread.currentThread());
                                    done.countDown();
                                })
                        .withExecutor(Executors.newVirtualThreadPerTaskExecutor());

        d.onEvent(sampleEvent((byte) 0x01));

        assertThat(done.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(handlerThread.get()).isNotNull();
        assertThat(handlerThread.get().isVirtual())
                .as("handler must run on a virtual thread when executor is virtual")
                .isTrue();
    }

    @Test
    void withoutExecutorRunsHandlerOnCallerThread() {
        AtomicReference<Thread> handlerThread = new AtomicReference<>();
        ConsumerDispatcher d = ConsumerDispatcher.chain(ev -> handlerThread.set(Thread.currentThread()));

        d.onEvent(sampleEvent((byte) 0x02));

        assertThat(handlerThread.get())
                .as("handler must run on the caller thread when no executor is set")
                .isSameAs(Thread.currentThread());
    }

    private static OndeEvent sampleEvent(byte b) {
        byte[] hash = new byte[32];
        java.util.Arrays.fill(hash, b);
        return new OndeEvent(
                new EventHash(hash),
                EventHash.GENESIS,
                1L,
                new byte[32],
                new byte[32],
                new byte[] {b},
                new byte[64],
                List.of());
    }
}
