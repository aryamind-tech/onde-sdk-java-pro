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

import static org.assertj.core.api.Assertions.assertThat;

import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.pro.producer.EventProducer;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.index.IndexManager;
import io.onde.store.internal.index.RocksDbIndex;
import io.onde.store.producer.ProducerContext;
import io.onde.store.query.QueryBuilder;
import io.onde.store.query.QueryResult;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * F-STORE-QUERY-ERGONOMICS item 1 — verifies that
 * {@code WriteRequestBuilder.eventType(...)} propagates through to the F1-added 4-arg
 * {@code ProducerContext.writeEvent(payload, eventType, idempotencyToken, intendedAfter)} so the
 * downstream RocksDB query index actually populates {@code cf_type_time}.
 *
 * <p>Before this work item the SDK called the 3-arg overload exclusively, meaning every event
 * produced via {@code EventProducer.write().payload(...).send()} was indexed with empty
 * eventType and {@code QueryByEventType} returned empty results for SDK-driven corpora.
 */
class EventProducerEventTypePropagationTest {

    private static final String PRODUCER_ID = "evt-type-test";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;

    @TempDir Path tmp;

    private ProducerContext context;
    private RocksDbIndex index;
    private IndexManager indexManager;
    private EventProducer producer;

    @BeforeEach
    void setUp() throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        context = ProducerContext.open(tmp.resolve("data"), PRODUCER_ID, SHARD, SEGMENT_SIZE, kp);
        index = new RocksDbIndex(tmp.resolve("idx"));
        indexManager = new IndexManager(index, 0L, false);
        context.attachIndexManager(indexManager);
        producer = EventProducer.wrap(context);
    }

    @AfterEach
    void tearDown() throws IOException {
        if (indexManager != null) indexManager.close();
        if (index != null) index.close();
        if (context != null) context.close();
    }

    @Test
    void eventTypeFlagPopulatesCfTypeTimeIndex() throws IOException {
        // Write three events of two types via the SDK.
        OndeEvent payment1 = producer.write().payload("p1".getBytes()).eventType("payment.processed").send();
        OndeEvent order1 = producer.write().payload("o1".getBytes()).eventType("order.placed").send();
        OndeEvent payment2 = producer.write().payload("p2".getBytes()).eventType("payment.processed").send();

        // QueryByEventType against the in-process index returns ONLY the two payment events.
        QueryResult r =
                new QueryBuilder(index)
                        .eventType("payment.processed")
                        .fromHlc(0L)
                        .toHlc(Long.MAX_VALUE)
                        .execute();

        assertThat(r.size()).isEqualTo(2);
        assertThat(hexed(r.eventHashes()))
                .containsExactlyInAnyOrder(
                        HexFormat.of().formatHex(payment1.hash().toByteArray()),
                        HexFormat.of().formatHex(payment2.hash().toByteArray()));

        // The order event should not appear in the payment query.
        assertThat(hexed(r.eventHashes()))
                .doesNotContain(HexFormat.of().formatHex(order1.hash().toByteArray()));
    }

    @Test
    void noEventTypeFlagPreservesLegacyBehaviour() throws IOException {
        // Two events without .eventType() → indexed with empty event_type (legacy path).
        OndeEvent ev1 = producer.write().payload("a".getBytes()).send();
        OndeEvent ev2 = producer.write().payload("b".getBytes()).send();

        // QueryBySequence finds both — proves indexing happened on cf_seq.
        QueryResult r = new QueryBuilder(index).fromSeq(0L).toSeq(Long.MAX_VALUE).execute();
        assertThat(r.size()).isEqualTo(2);

        // But QueryByEventType("any.value") finds none — empty event_type isn't queryable by type.
        QueryResult byType =
                new QueryBuilder(index)
                        .eventType("anything")
                        .fromHlc(0L)
                        .toHlc(Long.MAX_VALUE)
                        .execute();
        assertThat(byType.size()).isZero();

        // Sanity: the two events have distinct hashes.
        assertThat(ev1.hash()).isNotEqualTo(ev2.hash());
    }

    private static List<String> hexed(List<byte[]> hashes) {
        return hashes.stream()
                .map(b -> HexFormat.of().formatHex(b))
                .collect(Collectors.toList());
    }
}
