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

import io.onde.protocol.event.OndeEvent;

/**
 * Pulls the correlation key out of an input event so the join can group related inputs into one
 * aggregation window. The key must be deterministic and stable across all inputs that belong to the
 * same window — typically a domain identifier embedded in the event payload (order id, trade id,
 * request id).
 *
 * <p>Implementations may parse JSON, decode protobuf, hash a sub-region of the payload, or invoke a
 * domain-specific decoder — the SDK does not prescribe a payload format. Framework integrations
 * (Spring, Quarkus, etc.) bridge the {@code correlationKey} string from
 * {@code @OndeAggregationProducer} to a concrete extractor.
 */
@FunctionalInterface
public interface CorrelationKeyExtractor {

    /** Return the join key for {@code event}, or throw if the event is malformed. */
    String extract(OndeEvent event);
}
