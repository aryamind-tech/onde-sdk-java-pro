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
package io.onde.sdk.pro.persistence.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.onde.protocol.event.EventHash;
import io.onde.sdk.persistence.ChainHead;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class EmbeddedPersistenceTest {

    // ---------- EmbeddedChainHeadStore ----------

    @Test
    void chainHeadEmptyOnFreshStore(@TempDir Path tmp) {
        try (EmbeddedChainHeadStore store = new EmbeddedChainHeadStore(tmp)) {
            assertThat(store.getHead("p", 0)).isEmpty();
        }
    }

    @Test
    void chainHeadFullTriplePersisted(@TempDir Path tmp) {
        try (EmbeddedChainHeadStore store = new EmbeddedChainHeadStore(tmp)) {
            ChainHead next = new ChainHead(new EventHash(repeated((byte) 0xAA)), 7L, 9999L);
            assertThat(store.compareAndSwap("p", 0, ChainHead.GENESIS, next)).isTrue();

            // Unlike StoreBacked (D47.3 simplification), Embedded persists all three fields.
            ChainHead read = store.getHead("p", 0).orElseThrow();
            assertThat(read).isEqualTo(next);
        }
    }

    @Test
    void chainHeadCasFailsOnMismatchedExpected(@TempDir Path tmp) {
        try (EmbeddedChainHeadStore store = new EmbeddedChainHeadStore(tmp)) {
            ChainHead first = new ChainHead(new EventHash(repeated((byte) 0x01)), 1L, 1L);
            store.compareAndSwap("p", 0, ChainHead.GENESIS, first);

            ChainHead wrong = new ChainHead(new EventHash(repeated((byte) 0xFF)), 1L, 1L);
            ChainHead next = new ChainHead(new EventHash(repeated((byte) 0x02)), 2L, 2L);
            assertThat(store.compareAndSwap("p", 0, wrong, next)).isFalse();
            assertThat(store.getHead("p", 0).orElseThrow()).isEqualTo(first);
        }
    }

    @Test
    void chainHeadPersistsAcrossReopen(@TempDir Path tmp) {
        ChainHead head = new ChainHead(new EventHash(repeated((byte) 0xC0)), 42L, 12345L);
        try (EmbeddedChainHeadStore s = new EmbeddedChainHeadStore(tmp)) {
            s.compareAndSwap("p", 0, ChainHead.GENESIS, head);
        }
        try (EmbeddedChainHeadStore s = new EmbeddedChainHeadStore(tmp)) {
            assertThat(s.getHead("p", 0).orElseThrow()).isEqualTo(head);
        }
    }

    // ---------- EmbeddedConsumerCheckpointer ----------

    @Test
    void checkpointEmptyOnFreshStore(@TempDir Path tmp) {
        try (EmbeddedConsumerCheckpointer cp = new EmbeddedConsumerCheckpointer(tmp)) {
            assertThat(cp.getCheckpoint("c", "p")).isEmpty();
        }
    }

    @Test
    void checkpointRoundTripIncludesSeqAndHlc(@TempDir Path tmp) {
        try (EmbeddedConsumerCheckpointer cp = new EmbeddedConsumerCheckpointer(tmp)) {
            ChainHead pos = new ChainHead(new EventHash(repeated((byte) 0xAB)), 99L, 12345L);
            cp.recordCheckpoint("consumer-1", "producer-a", pos);
            assertThat(cp.getCheckpoint("consumer-1", "producer-a").orElseThrow()).isEqualTo(pos);
        }
    }

    @Test
    void checkpointPersistsAcrossReopen(@TempDir Path tmp) {
        ChainHead pos = new ChainHead(new EventHash(repeated((byte) 0x55)), 17L, 71L);
        try (EmbeddedConsumerCheckpointer cp = new EmbeddedConsumerCheckpointer(tmp)) {
            cp.recordCheckpoint("c", "p", pos);
        }
        try (EmbeddedConsumerCheckpointer cp = new EmbeddedConsumerCheckpointer(tmp)) {
            assertThat(cp.getCheckpoint("c", "p").orElseThrow()).isEqualTo(pos);
        }
    }

    @Test
    void checkpointPerConsumerProducerIsolation(@TempDir Path tmp) {
        try (EmbeddedConsumerCheckpointer cp = new EmbeddedConsumerCheckpointer(tmp)) {
            cp.recordCheckpoint("c1", "p1", new ChainHead(new EventHash(repeated((byte) 0x01)), 1L, 1L));
            cp.recordCheckpoint("c2", "p1", new ChainHead(new EventHash(repeated((byte) 0x02)), 2L, 2L));

            assertThat(cp.getCheckpoint("c1", "p1").orElseThrow().producerSeq()).isEqualTo(1L);
            assertThat(cp.getCheckpoint("c2", "p1").orElseThrow().producerSeq()).isEqualTo(2L);
            assertThat(cp.getCheckpoint("c1", "p2")).isEmpty();
        }
    }

    @Test
    void closedStoreRejectsOperations(@TempDir Path tmp) {
        EmbeddedChainHeadStore s = new EmbeddedChainHeadStore(tmp);
        s.close();
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalStateException.class, () -> s.getHead("p", 0));
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }
}
