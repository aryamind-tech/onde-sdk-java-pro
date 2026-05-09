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

/**
 * What a {@link BufferEvictionPolicy} decides to do with a buffered event whose TTL has elapsed
 * before all its predecessors arrived (D44.2 / 09.08).
 *
 * <p>Per D44.2 anti-pattern: {@code DROP} is silent data loss and SHOULD NOT be the default. The
 * v0.1.0 default policy ({@link AnomalyEmittingEvictionPolicy}) returns
 * {@link #DELIVER_WITH_ANOMALY}.
 */
public enum EvictionAction {
    /**
     * Drop the event silently. Use only when the consumer's correctness story tolerates silent
     * data loss — typically not at all in v0.1.0.
     */
    DROP,

    /**
     * Deliver the event AND emit an {@code anomaly.predecessor_missing} event to the consumer's
     * correction audit log. Default v0.1.0 behaviour. The downstream consumer sees the original
     * event AND knows that one or more declared predecessors never arrived.
     */
    DELIVER_WITH_ANOMALY,

    /**
     * Deliver the event without surfacing an anomaly. Use when the missing predecessor is known
     * to the consumer to be acceptable (e.g. an at-least-once stream where the dependent event is
     * idempotent).
     */
    DELIVER_SILENT
}
