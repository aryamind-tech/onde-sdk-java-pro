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
package io.onde.sdk.pro.lifecycle;

import io.onde.protocol.event.OndeEvent;
import java.io.IOException;
import java.security.PublicKey;
import java.time.Instant;

/**
 * Producer-lifecycle API (T14, prompt 03.04). Writes authoritative lifecycle events to the reserved
 * {@code lifecycle/{producerId}} chain — separate from the data chain so consumers can subscribe to
 * lifecycle transitions without scanning every data event.
 *
 * <p>Each call here writes one event to the lifecycle chain. The event is signed by the producer's
 * normal signing key (the same key that signs data events) — the OndeEvent envelope authenticates
 * the lifecycle action the same way it authenticates a data write. {@link #transfer(PublicKey,
 * byte[])} requires a second signature from the new key, embedded in the payload, so a verifier can
 * prove control of the new keypair before promoting it.
 *
 * <p>Lifecycle events are NOT embedded in the data chain. The separation is deliberate: data
 * consumers iterate the data chain at full throughput; framework code subscribes to the lifecycle
 * chain at low frequency. Mixing them would force every data consumer to filter lifecycle events
 * out of every batch.
 */
public interface LifecycleApi {

    /**
     * Announce a planned suspension. Writes a {@code ProducerSuspended} event to the lifecycle
     * chain. Reorder buffers downstream pause TTL countdown for events depending on this producer.
     *
     * @param reason free-form human-readable reason (e.g. {@code "MAINTENANCE"})
     * @param expectedResumeAt expected resume time, or {@code null} if unknown
     */
    OndeEvent suspend(String reason, Instant expectedResumeAt) throws IOException;

    /**
     * Announce that a previously-suspended producer has resumed. Writes a {@code ProducerResumed}
     * event. Reorder buffers downstream restart their TTL countdown.
     */
    OndeEvent resume() throws IOException;

    /**
     * Announce a permanent decommissioning. Writes a {@code ProducerDecommissioned} event. Reorder
     * buffers downstream FAIL_FAST any pending dependencies on this producer; the trust store flags
     * the producer inactive (week 7).
     *
     * @param reason free-form (e.g. {@code "SERVICE_RETIRED"}, {@code "SUDDEN_FAILURE"})
     * @param successorProducerId optional pointer to the replacement producer, or {@code null}
     */
    OndeEvent decommission(String reason, String successorProducerId) throws IOException;

    /**
     * Announce ownership/key transfer. Dual-signed: the OndeEvent envelope is signed by the OLD key
     * (the producer is still operating under that identity at write time); the new key signature
     * lives inside the payload, allowing a verifier to confirm control of the new keypair.
     *
     * @param newPublicKey the public half of the new keypair
     * @param newKeySignature ECDSA signature by the new private key over the canonical
     *     transferred-event preimage; the SDK does not own the new private key, so callers must
     *     produce this signature themselves before calling
     */
    OndeEvent transfer(PublicKey newPublicKey, byte[] newKeySignature) throws IOException;
}
