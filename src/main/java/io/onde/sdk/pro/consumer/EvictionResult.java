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

import io.onde.protocol.event.OndeEvent;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Result of a {@link ReorderBuffer#evictExpired()} sweep (D44.2 / 09.08). Lists events the
 * eviction policy decided to deliver (with or without anomaly) so the dispatcher can hand them to
 * the consumer; counts the silent drops and the per-action totals for metrics. Returned by both
 * the buffer's bulk sweep and by individual {@link BufferEvictionPolicy#onTimeout} calls (the
 * single-event variant uses a one-element delivered list).
 */
public record EvictionResult(
        List<OndeEvent> deliveredWithAnomaly,
        List<OndeEvent> deliveredSilent,
        int dropped) {

    public EvictionResult {
        Objects.requireNonNull(deliveredWithAnomaly, "deliveredWithAnomaly");
        Objects.requireNonNull(deliveredSilent, "deliveredSilent");
        if (dropped < 0) {
            throw new IllegalArgumentException("dropped must be non-negative, got " + dropped);
        }
        deliveredWithAnomaly = List.copyOf(deliveredWithAnomaly);
        deliveredSilent = List.copyOf(deliveredSilent);
    }

    /** Empty result — no events expired. */
    public static EvictionResult empty() {
        return new EvictionResult(Collections.emptyList(), Collections.emptyList(), 0);
    }

    /** Single-event result for {@link EvictionAction#DELIVER_WITH_ANOMALY}. */
    public static EvictionResult anomalyDelivered(OndeEvent event) {
        return new EvictionResult(List.of(event), Collections.emptyList(), 0);
    }

    /** Single-event result for {@link EvictionAction#DELIVER_SILENT}. */
    public static EvictionResult silentDelivered(OndeEvent event) {
        return new EvictionResult(Collections.emptyList(), List.of(event), 0);
    }

    /** Single-event result for {@link EvictionAction#DROP}. */
    public static EvictionResult drop() {
        return new EvictionResult(Collections.emptyList(), Collections.emptyList(), 1);
    }

    /** Total events accounted for (delivered or dropped). */
    public int total() {
        return deliveredWithAnomaly.size() + deliveredSilent.size() + dropped;
    }
}
