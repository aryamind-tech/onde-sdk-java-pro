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
package io.onde.sdk.pro.aggregation;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Snapshot of one in-flight aggregation window — the events received so far, keyed by their input
 * log name. The shape mirrors the {@code aggregation.partial} record described in T11 §12.2 except
 * that the SDK stores the full {@link OndeEvent} per slot rather than only its hash, so recovery
 * can reconstruct the join inputs without consulting upstream chains.
 *
 * <p>The {@code received} map is preserved in insertion order via {@link LinkedHashMap}; for new
 * partials this is the order inputs arrived, and for recovered partials it's the order produced by
 * {@link PartialAggregationStore} during decode.
 */
public record PartialState(String correlationKey, Map<String, OndeEvent> received) {

    public PartialState {
        Objects.requireNonNull(correlationKey, "correlationKey");
        Objects.requireNonNull(received, "received");
        // Defensive copy preserves caller-provided iteration order.
        received = Collections.unmodifiableMap(new LinkedHashMap<>(received));
    }

    /** True iff every declared input has supplied an event for this window. */
    public boolean isComplete(int expectedInputs) {
        return received.size() == expectedInputs;
    }

    /**
     * Lexicographically-sorted hashes of the events folded into this partial so far (D44.9, F-18
     * closure). Derived in-memory from {@link #received()} — NOT persisted to disk; the on-disk
     * format version stays at 1 (D44.5) because the full {@link OndeEvent} per slot is already
     * encoded and the hashes are reconstructable on decode.
     *
     * <p>Used by {@link AggregationProducerProcessor#recover()} to feed a deterministic {@code
     * received_hash} into the replay-path {@link PartialAggregationEmitter#emitPartial(PartialState,
     * EventHash) emission} so the re-emission produces a byte-identical {@code AggregationPartial}
     * payload to the original (D44.9 byte-identity guarantee).
     */
    public List<EventHash> foldedInputHashes() {
        List<EventHash> hashes = new ArrayList<>(received.size());
        for (OndeEvent e : received.values()) {
            hashes.add(e.hash());
        }
        hashes.sort(
                Comparator.comparing(
                        EventHash::toHex, Comparator.nullsFirst(Comparator.naturalOrder())));
        return List.copyOf(hashes);
    }
}
