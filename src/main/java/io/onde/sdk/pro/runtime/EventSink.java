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
package io.onde.sdk.pro.runtime;

import io.onde.protocol.event.OndeEvent;

/**
 * Pluggable destination for events emitted by the {@link OndeRuntime} (D47, prompt 09.11).
 * Implementations decide where the encoded event bytes go: a local Chronicle Queue segment, an
 * Onde Store node via gRPC, or a test fixture buffer.
 *
 * <p>Called by the runtime AFTER a successful chain-head CAS — the event's hash is committed as
 * the producer's new head before the sink sees it. Sink failure does NOT roll back the head
 * (at-least-once delivery to the sink). Callers requiring exactly-once should use {@code
 * @OndeAggregationProducer} (D44).
 */
@FunctionalInterface
public interface EventSink {

    /**
     * Persist {@code event}. May block on I/O. Throwing aborts the producer call (the head has
     * already advanced; the failure is reported to the caller for application-level retry).
     */
    void accept(OndeEvent event) throws Exception;
}
