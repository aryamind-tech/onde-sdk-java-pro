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
/**
 * Aggregation Producer runtime (T11/T12). Bridges the {@code @OndeAggregationProducer} declaration
 * to the producer write path: durable per-window join state in {@link
 * io.onde.sdk.pro.aggregation.PartialAggregationStore}, automatic idempotency-token derivation, and
 * automatic {@code intendedAfter} population on the output event.
 */
package io.onde.sdk.pro.aggregation;
