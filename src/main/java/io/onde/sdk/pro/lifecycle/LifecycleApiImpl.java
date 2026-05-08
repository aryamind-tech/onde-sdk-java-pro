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

import com.google.protobuf.ByteString;
import io.onde.protocol.crypto.KeyFingerprint;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.proto.LifecycleEvent;
import io.onde.protocol.lifecycle.proto.ProducerDecommissioned;
import io.onde.protocol.lifecycle.proto.ProducerResumed;
import io.onde.protocol.lifecycle.proto.ProducerSuspended;
import io.onde.protocol.lifecycle.proto.ProducerTransferred;
import io.onde.protocol.producer.WriteResult;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.security.PublicKey;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Default {@link LifecycleApi}. Wraps the lifecycle-chain {@link ProducerContext} (the {@code
 * lifecycle/{producerId}} chain) and the data-chain {@link ProducerContext} so it can stamp the
 * data chain's current head into {@code last_event_hash} fields without needing a separate query
 * path.
 *
 * <p>Events are written through the standard {@link ProducerContext#writeEvent(byte[], byte[],
 * java.util.List)} path — no special-case storage, no special-case replication. The lifecycle chain
 * is verifiable by exactly the same {@code ChainVerifier} that walks data chains.
 */
public final class LifecycleApiImpl implements LifecycleApi {

    private final ProducerContext lifecycleContext;
    private final ProducerContext dataContext;
    private final Clock clock;

    public LifecycleApiImpl(ProducerContext lifecycleContext, ProducerContext dataContext) {
        this(lifecycleContext, dataContext, Clock.systemUTC());
    }

    public LifecycleApiImpl(
            ProducerContext lifecycleContext, ProducerContext dataContext, Clock clock) {
        this.lifecycleContext = Objects.requireNonNull(lifecycleContext, "lifecycleContext");
        this.dataContext = Objects.requireNonNull(dataContext, "dataContext");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public OndeEvent suspend(String reason, Instant expectedResumeAt) throws IOException {
        Objects.requireNonNull(reason, "reason");
        ProducerSuspended.Builder body =
                ProducerSuspended.newBuilder()
                        .setProducerId(dataContext.producerId())
                        .setReason(reason)
                        .setLastEventHash(headBytes(dataContext));
        if (expectedResumeAt != null) {
            body.setExpectedResumeAt(expectedResumeAt.toEpochMilli());
        }
        LifecycleEvent payload = LifecycleEvent.newBuilder().setSuspended(body.build()).build();
        return write(payload);
    }

    @Override
    public OndeEvent resume() throws IOException {
        ProducerResumed body =
                ProducerResumed.newBuilder()
                        .setProducerId(dataContext.producerId())
                        .setResumedAt(clock.millis())
                        .build();
        LifecycleEvent payload = LifecycleEvent.newBuilder().setResumed(body).build();
        return write(payload);
    }

    @Override
    public OndeEvent decommission(String reason, String successorProducerId) throws IOException {
        Objects.requireNonNull(reason, "reason");
        ProducerDecommissioned.Builder body =
                ProducerDecommissioned.newBuilder()
                        .setProducerId(dataContext.producerId())
                        .setReason(reason)
                        .setLastEventHash(headBytes(dataContext));
        if (successorProducerId != null) {
            body.setSuccessorProducerId(successorProducerId);
        }
        LifecycleEvent payload =
                LifecycleEvent.newBuilder().setDecommissioned(body.build()).build();
        return write(payload);
    }

    @Override
    public OndeEvent transfer(PublicKey newPublicKey, byte[] newKeySignature) throws IOException {
        Objects.requireNonNull(newPublicKey, "newPublicKey");
        Objects.requireNonNull(newKeySignature, "newKeySignature");
        ProducerTransferred body =
                ProducerTransferred.newBuilder()
                        .setProducerId(dataContext.producerId())
                        .setOldProducerKeyFingerprint(
                                ByteString.copyFrom(dataContext.producerKeyFingerprint()))
                        .setNewProducerKey(ByteString.copyFrom(newPublicKey.getEncoded()))
                        .setNewKeySignature(ByteString.copyFrom(newKeySignature))
                        .build();
        LifecycleEvent payload = LifecycleEvent.newBuilder().setTransferred(body).build();
        return write(payload);
    }

    /**
     * Compute the lifecycle producer-id for a given data producer-id. Convenience wrapper around
     * {@link io.onde.protocol.lifecycle.LifecycleProducerId#forProducer}.
     */
    public static String lifecycleProducerIdFor(String dataProducerId) {
        return io.onde.protocol.lifecycle.LifecycleProducerId.forProducer(dataProducerId);
    }

    /** True iff this API has the same producer-id as {@code dataContext}. Test-visible. */
    String dataProducerId() {
        return dataContext.producerId();
    }

    private OndeEvent write(LifecycleEvent payload) throws IOException {
        WriteResult result = lifecycleContext.writeEvent(payload.toByteArray(), null, List.of());
        if (result instanceof WriteResult.Written written) {
            return written.event();
        }
        throw new IOException(
                "lifecycle write returned unexpected result: " + result.getClass().getSimpleName());
    }

    private static ByteString headBytes(ProducerContext context) {
        EventHash head = context.currentHead();
        return ByteString.copyFrom(head.toByteArray());
    }

    /**
     * No-op holder so static-analysis tools that flag unused imports don't strip {@link
     * KeyFingerprint} — the import documents the canonical fingerprint format used in the
     * transferred event payload.
     */
    @SuppressWarnings("unused")
    private static final Class<?> FINGERPRINT_DOC = KeyFingerprint.class;
}
