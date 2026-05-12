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

import io.onde.protocol.crypto.KeyFingerprint;
import io.onde.protocol.event.EventHash;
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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * LAUNCH.05.03 scenario 05 — multi-party signing E2E pipeline.
 *
 * <p>Exercises the {@link MultiPartyProducerInvoker} production path with three ephemeral signers
 * (primary + 2 co-signers) producing 100 multi-party events into a real chain (real
 * {@link EmbeddedChainHeadStore}, real ECDSA P-256 signatures, real preimage construction). Walks
 * the resulting event stream end-to-end and asserts:
 *
 * <ul>
 *   <li>chain integrity via {@code parentHash} linkage from GENESIS through all 100 events;
 *   <li>every event has {@code MultiPartyMode.REQUIRED_ALL};
 *   <li>every event carries exactly 3 signatures (primary + 2 co-signers);
 *   <li>every event's signatures all validate via {@link MultiPartySignatureVerifier} when given
 *       the live keypair-to-fingerprint map — i.e. no single-party events leaked, no signature
 *       was forged or replayed, and every signer's key is on the chain;
 *   <li>signer ordering is deterministic (primary first, then additionalSigners in declaration
 *       order) per D49.3.
 * </ul>
 *
 * <p>Differs from the existing {@link MultiPartyProducerInvokerTest} which produces a single event
 * + verifies it: this scenario validates the path at scale (100 events) and asserts chain integrity
 * across the full multi-party event stream, which is the customer pipeline shape (a chain of
 * approvals / contracts / governance decisions, all co-signed).
 *
 * <p>Wall-clock duration: ~2s for 100 events. Cheap enough to keep in the Stage C E2E gate.
 */
class MultiPartySigningE2ETest {

    private static final int EVENT_COUNT = 100;
    private static final byte[] SCHEMA = filled((byte) 0x42);

    @Test
    @DisplayName(
            "multi-party-signing-at-scale — 100 REQUIRED_ALL events × 3 signers each verify cleanly with chain integrity")
    void multiPartySigningAtScale(@TempDir Path tmp) throws Exception {
        // --------------------------------------------------------------------
        // 1) Three ephemeral signers (test-only ECDSA P-256 keypairs).
        // --------------------------------------------------------------------
        Signer primary = freshSigner();
        Signer co1 = freshSigner();
        Signer co2 = freshSigner();

        MultiPartySignerRegistry reg = new MultiPartySignerRegistry();
        reg.register("co1", mpSignerOf(co1.signer, co1.fingerprint));
        reg.register("co2", mpSignerOf(co2.signer, co2.fingerprint));

        // --------------------------------------------------------------------
        // 2) Real chain head store + real event sink that captures every emit.
        // --------------------------------------------------------------------
        try (EmbeddedChainHeadStore headStore =
                new EmbeddedChainHeadStore(tmp.resolve("head"))) {
            List<OndeEvent> captured = new ArrayList<>();
            EventSink sink = captured::add;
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

            // ----------------------------------------------------------------
            // 3) Produce EVENT_COUNT multi-party events. Each invocation runs
            //    the full production path: preimage construction, primary
            //    sign + co-signer sign via the registry, OndeEvent build,
            //    chain head advance, sink dispatch.
            // ----------------------------------------------------------------
            String producerId = "scenario-05-approvals";
            int shard = 0;
            for (int i = 0; i < EVENT_COUNT; i++) {
                byte[] payload = ("approval-" + i).getBytes();
                OndeEvent ev =
                        invoker.invoke(
                                producerId,
                                shard,
                                SCHEMA,
                                payload,
                                List.of("co1", "co2"),
                                /* thresholdRequired = 0 → REQUIRED_ALL */ 0);
                assertThat(ev).as("invoke returned an event at iteration %d", i).isNotNull();
            }

            assertThat(captured).hasSize(EVENT_COUNT);

            // ----------------------------------------------------------------
            // 4) Build the live fingerprint → public-key map the verifier
            //    will consult. Mirrors how a customer's verifier resolves
            //    keys (out-of-band registry handoff).
            // ----------------------------------------------------------------
            Map<String, PublicKey> keysByHex = new HashMap<>();
            HexFormat hex = HexFormat.of();
            keysByHex.put(hex.formatHex(primary.fingerprint), primary.pub);
            keysByHex.put(hex.formatHex(co1.fingerprint), co1.pub);
            keysByHex.put(hex.formatHex(co2.fingerprint), co2.pub);

            // ----------------------------------------------------------------
            // 5) Walk every event. Chain integrity from GENESIS forward,
            //    per-event signature validation via the production verifier,
            //    multi-party invariants (mode + signer count + ordering).
            // ----------------------------------------------------------------
            EventHash expectedParent = EventHash.GENESIS;
            for (int i = 0; i < captured.size(); i++) {
                OndeEvent ev = captured.get(i);

                assertThat(ev.parentHash())
                        .as("chain integrity at iteration %d (hash=%s)", i, ev.hash())
                        .isEqualTo(expectedParent);
                expectedParent = ev.hash();

                assertThat(ev.multiPartyMode())
                        .as("event %d must be REQUIRED_ALL multi-party", i)
                        .isEqualTo(MultiPartyMode.REQUIRED_ALL);
                assertThat(ev.additionalSigners())
                        .as("event %d must carry exactly 2 additional signers", i)
                        .hasSize(2);
                assertThat(ev.signatures())
                        .as("event %d must carry exactly 3 signatures (primary + 2 co)", i)
                        .hasSize(3);

                // D49.3 — additionalSigners ordering matches declaration order
                // (co1 first, co2 second). Defensive check: this is part of
                // the canonical preimage and a mis-order would produce a
                // signature that the verifier won't accept against the
                // declared signer's public key.
                assertThat(ev.additionalSigners().get(0))
                        .as("event %d additionalSigners[0] must be co1's fingerprint", i)
                        .isEqualTo(co1.fingerprint);
                assertThat(ev.additionalSigners().get(1))
                        .as("event %d additionalSigners[1] must be co2's fingerprint", i)
                        .isEqualTo(co2.fingerprint);

                MultiPartyVerificationResult vr =
                        MultiPartySignatureVerifier.verify(
                                ev, fp -> keysByHex.get(hex.formatHex(fp)));
                if (!vr.verified()) {
                    String reason =
                            (vr instanceof MultiPartyVerificationResult.Failed f)
                                    ? f.reason()
                                    : "(unexpected result type " + vr.getClass() + ")";
                    throw new AssertionError(
                            "event " + i + " failed multi-party verification: " + reason);
                }
            }

            // ----------------------------------------------------------------
            // 6) Chain head store reflects the final event's hash.
            // ----------------------------------------------------------------
            ChainHead head = headStore.getHead(producerId, shard).orElseThrow();
            assertThat(head.hash()).isEqualTo(captured.get(EVENT_COUNT - 1).hash());
        }
    }

    // ------------------------------------------------------------------------
    // helpers — mirror MultiPartyProducerInvokerTest's pattern
    // ------------------------------------------------------------------------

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

    private static byte[] filled(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }
}
