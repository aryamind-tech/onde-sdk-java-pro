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
package io.onde.sdk.pro.multiparty;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.crypto.KeyFingerprint;
import io.onde.protocol.event.MultiPartyMode;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.sdk.EventSigner;
import io.onde.sdk.multiparty.MultiPartyEventSigner;
import io.onde.sdk.persistence.ChainHead;
import io.onde.sdk.pro.persistence.internal.EmbeddedChainHeadStore;
import io.onde.sdk.pro.runtime.EventSink;
import io.onde.sdk.pro.runtime.OndeMetrics;
import io.onde.verify.chain.MultiPartySignatureVerifier;
import io.onde.verify.chain.MultiPartySignatureVerifier.MultiPartyVerificationResult;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PublicKey;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MultiPartyProducerInvokerTest {

    private static final byte[] SCHEMA = repeated((byte) 0x77);

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }

    private record Signer(PublicKey pub, EventSigner signer, byte[] fingerprint) {}

    private static Signer freshSigner() throws Exception {
        KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
        gen.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair kp = gen.generateKeyPair();
        return new Signer(
                kp.getPublic(),
                new EventSigner(kp.getPrivate()),
                KeyFingerprint.fingerprint(kp.getPublic()));
    }

    private static MultiPartyEventSigner mpSignerOf(EventSigner signer, byte[] fingerprint) {
        return new MultiPartyEventSigner() {
            @Override
            public byte[] signAsSigner(byte[] preimage) {
                return signer.sign(preimage);
            }

            @Override
            public byte[] signerFingerprint() {
                return fingerprint.clone();
            }
        };
    }

    @Test
    void requiredAllInvokeProducesVerifiableEvent(@TempDir Path tmp) throws Exception {
        Signer primary = freshSigner();
        Signer co1 = freshSigner();
        Signer co2 = freshSigner();

        MultiPartySignerRegistry reg = new MultiPartySignerRegistry();
        reg.register("co1", mpSignerOf(co1.signer, co1.fingerprint));
        reg.register("co2", mpSignerOf(co2.signer, co2.fingerprint));

        EmbeddedChainHeadStore headStore =
                new EmbeddedChainHeadStore(tmp.resolve("head"));
        List<OndeEvent> sinkEvents = new ArrayList<>();
        EventSink sink = sinkEvents::add;
        OndeMetrics metrics = new OndeMetrics();
        HybridLogicalClock clock = new HybridLogicalClock();

        MultiPartyProducerInvoker invoker =
                new MultiPartyProducerInvoker(
                        headStore,
                        primary.signer,
                        primary.fingerprint,
                        clock,
                        sink,
                        metrics,
                        reg);

        OndeEvent ev =
                invoker.invoke(
                        "approvals",
                        0,
                        SCHEMA,
                        "approve-payment-42".getBytes(),
                        List.of("co1", "co2"),
                        0);

        assertThat(ev.multiPartyMode()).isEqualTo(MultiPartyMode.REQUIRED_ALL);
        assertThat(ev.additionalSigners()).hasSize(2);
        assertThat(ev.signatures()).hasSize(3);
        assertThat(sinkEvents).hasSize(1);

        // Verify with the verifier — registry maps fingerprint to public key.
        Map<String, PublicKey> keysByHex = new HashMap<>();
        keysByHex.put(HexFormat.of().formatHex(primary.fingerprint), primary.pub);
        keysByHex.put(HexFormat.of().formatHex(co1.fingerprint), co1.pub);
        keysByHex.put(HexFormat.of().formatHex(co2.fingerprint), co2.pub);
        MultiPartyVerificationResult vr =
                MultiPartySignatureVerifier.verify(
                        ev, fp -> keysByHex.get(HexFormat.of().formatHex(fp)));
        assertThat(vr.verified()).as("annotation-driven multi-party event must verify").isTrue();

        // Chain head advanced.
        ChainHead head = headStore.getHead("approvals", 0).orElseThrow();
        assertThat(head.hash()).isEqualTo(ev.hash());
    }

    @Test
    void thresholdInvokeProducesVerifiableEvent(@TempDir Path tmp) throws Exception {
        Signer p = freshSigner();
        Signer s2 = freshSigner();
        Signer s3 = freshSigner();
        Signer s4 = freshSigner();
        Signer s5 = freshSigner();

        MultiPartySignerRegistry reg = new MultiPartySignerRegistry();
        reg.register("member-2", mpSignerOf(s2.signer, s2.fingerprint));
        reg.register("member-3", mpSignerOf(s3.signer, s3.fingerprint));
        reg.register("member-4", mpSignerOf(s4.signer, s4.fingerprint));
        reg.register("member-5", mpSignerOf(s5.signer, s5.fingerprint));

        EmbeddedChainHeadStore headStore =
                new EmbeddedChainHeadStore(tmp.resolve("head"));
        EventSink sink = e -> {};
        OndeMetrics metrics = new OndeMetrics();
        HybridLogicalClock clock = new HybridLogicalClock();

        MultiPartyProducerInvoker invoker =
                new MultiPartyProducerInvoker(
                        headStore, p.signer, p.fingerprint, clock, sink, metrics, reg);

        // 5 signers (primary + 4 co), threshold = 3. Sync invoker collects all 5.
        OndeEvent ev =
                invoker.invoke(
                        "governance",
                        0,
                        SCHEMA,
                        "board-decision".getBytes(),
                        List.of("member-2", "member-3", "member-4", "member-5"),
                        3);
        assertThat(ev.multiPartyMode()).isEqualTo(MultiPartyMode.THRESHOLD);
        assertThat(ev.thresholdRequired()).isEqualTo(3);
        assertThat(ev.signatures()).hasSize(5); // sync collects all

        Map<String, PublicKey> keysByHex = new HashMap<>();
        keysByHex.put(HexFormat.of().formatHex(p.fingerprint), p.pub);
        keysByHex.put(HexFormat.of().formatHex(s2.fingerprint), s2.pub);
        keysByHex.put(HexFormat.of().formatHex(s3.fingerprint), s3.pub);
        keysByHex.put(HexFormat.of().formatHex(s4.fingerprint), s4.pub);
        keysByHex.put(HexFormat.of().formatHex(s5.fingerprint), s5.pub);
        MultiPartyVerificationResult vr =
                MultiPartySignatureVerifier.verify(
                        ev, fp -> keysByHex.get(HexFormat.of().formatHex(fp)));
        assertThat(vr.verified()).as("threshold annotation event must verify").isTrue();
    }

    @Test
    void missingSignerAliasThrowsTimeoutException(@TempDir Path tmp) throws Exception {
        Signer primary = freshSigner();
        MultiPartySignerRegistry reg = new MultiPartySignerRegistry(); // empty
        EmbeddedChainHeadStore headStore =
                new EmbeddedChainHeadStore(tmp.resolve("head"));
        MultiPartyProducerInvoker invoker =
                new MultiPartyProducerInvoker(
                        headStore,
                        primary.signer,
                        primary.fingerprint,
                        new HybridLogicalClock(),
                        e -> {},
                        new OndeMetrics(),
                        reg);
        assertThatThrownBy(
                        () ->
                                invoker.invoke(
                                        "approvals",
                                        0,
                                        SCHEMA,
                                        new byte[] {1},
                                        List.of("nonexistent"),
                                        0))
                .isInstanceOf(MultiPartyTimeoutException.class)
                .hasMessageContaining("nonexistent");
    }

    /**
     * Annotation-driven multi-party event has a hash byte-identical to a direct-API multi-party
     * event constructed with the same inputs. This is the analog of
     * {@code AnnotationVsDirectApiByteIdentityTest} for the multi-party path.
     */
    @Test
    void annotationVsDirectApiProduceSameHash(@TempDir Path tmp) throws Exception {
        Signer primary = freshSigner();
        Signer co1 = freshSigner();
        MultiPartySignerRegistry reg = new MultiPartySignerRegistry();
        reg.register("co1", mpSignerOf(co1.signer, co1.fingerprint));

        EmbeddedChainHeadStore headStore =
                new EmbeddedChainHeadStore(tmp.resolve("head"));
        // Lock HLC by stubbing — use a dedicated clock instance the invoker uses; we then
        // recompute the same hash via direct API by reading back the event's HLC.
        HybridLogicalClock clock = new HybridLogicalClock();
        MultiPartyProducerInvoker invoker =
                new MultiPartyProducerInvoker(
                        headStore,
                        primary.signer,
                        primary.fingerprint,
                        clock,
                        e -> {},
                        new OndeMetrics(),
                        reg);

        OndeEvent annotEvent =
                invoker.invoke(
                        "approvals", 0, SCHEMA, "x".getBytes(), List.of("co1"), 0);

        // Build a direct API event with the SAME inputs (HLC pulled from the annotation event).
        io.onde.protocol.event.EventHash directHash =
                io.onde.protocol.chain.HashComputer.computeHashMultiParty(
                        io.onde.protocol.event.EventHash.GENESIS,
                        annotEvent.hlc(),
                        SCHEMA,
                        primary.fingerprint,
                        MultiPartyMode.REQUIRED_ALL,
                        List.of(co1.fingerprint),
                        0,
                        "x".getBytes(),
                        List.of());
        assertThat(annotEvent.hash())
                .as("annotation-driven multi-party hash MUST equal direct-API hash")
                .isEqualTo(directHash);
    }
}
