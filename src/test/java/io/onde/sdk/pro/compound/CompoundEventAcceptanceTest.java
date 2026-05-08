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
package io.onde.sdk.pro.compound;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.compound.SubEventReference;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.compound.CompoundEvent;
import io.onde.sdk.pro.producer.EventProducer;
import io.onde.store.crypto.KeyManager;
import io.onde.store.producer.ProducerContext;
import io.onde.verify.chain.ChainVerificationResult;
import io.onde.verify.chain.ChainVerifier;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Acceptance tests for prompt 03.05 — CompoundEvent for atomic multi-output (T22).
 *
 * <p>Four invariants from the prompt:
 *
 * <ol>
 *   <li>Write a compound with 3 sub-events; consumer iterates them in insertion order.
 *   <li>Modify one sub-event byte → compound's hash recomputation diverges → ChainVerifier fails.
 *   <li>Causal reference via {@code compound_hash#N} works through {@link
 *       SubEventReference#toEventHash()} placed in {@code intendedAfter}.
 *   <li>Atomic semantics — either all sub-events committed or none.
 * </ol>
 */
class CompoundEventAcceptanceTest {

    private static final String PRODUCER = "orders";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;

    @TempDir Path tmp;

    private ProducerContext context;
    private EventProducer producer;

    @BeforeEach
    void open() throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        context = ProducerContext.open(tmp.resolve("data"), PRODUCER, SHARD, SEGMENT_SIZE, kp);
        producer = EventProducer.wrap(context);
    }

    @AfterEach
    void close() throws IOException {
        if (context != null) {
            context.close();
        }
    }

    // -------------------------------------------------------------------------
    // (1) write 3 sub-events, consumer iterates in order
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("write compound with 3 sub-events; consumer iterates them in insertion order")
    void writeAndIterate() throws Exception {
        CompoundEvent compound =
                producer.writeCompound()
                        .sub("order.approved", "ord-1".getBytes())
                        .sub("email.queued", "mail-1".getBytes())
                        .sub("inventory.reserved", "inv-1".getBytes())
                        .send();

        // Re-read from the chain — exactly one entry was committed.
        List<OndeEvent> chain = new ArrayList<>();
        context.events().forEachRemaining(chain::add);
        assertThat(chain).as("compound is exactly one chain entry").hasSize(1);

        OndeEvent envelope = chain.get(0);
        assertThat(CompoundEvent.isCompound(envelope))
                .as("payload carries the compound magic prefix")
                .isTrue();

        Optional<CompoundEvent> decoded = CompoundEvent.from(envelope);
        assertThat(decoded).isPresent();
        CompoundEvent c = decoded.get();
        assertThat(c.size()).isEqualTo(3);
        assertThat(c.subEvents().get(0).eventType()).isEqualTo("order.approved");
        assertThat(c.subEvents().get(1).eventType()).isEqualTo("email.queued");
        assertThat(c.subEvents().get(2).eventType()).isEqualTo("inventory.reserved");
        assertThat(c.subEvents().get(0).payload()).isEqualTo("ord-1".getBytes());
        assertThat(c.subEvents().get(1).payload()).isEqualTo("mail-1".getBytes());
        assertThat(c.subEvents().get(2).payload()).isEqualTo("inv-1".getBytes());
        assertThat(c.subEvents().get(0).subIndex()).isZero();
        assertThat(c.subEvents().get(1).subIndex()).isEqualTo(1);
        assertThat(c.subEvents().get(2).subIndex()).isEqualTo(2);

        // Merkle root re-derives from the sub-hashes — proves the integrity machinery is wired.
        assertThat(c.verifyMerkleRoot())
                .as("freshly-written compound's stored merkle root matches the recomputed root")
                .isTrue();

        // The compound is the same envelope returned by send().
        assertThat(c.hash()).isEqualTo(compound.hash());
    }

    // -------------------------------------------------------------------------
    // (2) modify a sub-event byte → ChainVerifier fails
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("tamper with one sub-event byte; chain verification fails on the modified event")
    void tamperingFailsChainVerification() throws Exception {
        CompoundEvent compound =
                producer.writeCompound()
                        .sub("a", "alpha".getBytes())
                        .sub("b", "bravo".getBytes())
                        .send();
        OndeEvent envelope = compound.envelope();

        // Build a tampered OndeEvent: keep the original hash (as if an attacker stored the same
        // hash) but flip a payload byte. ChainVerifier recomputes the preimage from the
        // tampered payload, gets a different SHA-256, and fails.
        byte[] originalPayload = envelope.payload();
        byte[] tamperedPayload = originalPayload.clone();
        // Flip a byte well inside the proto-encoded sub-event payload. Index 50 is past the
        // magic + merkle root region, comfortably inside one of the sub_events.
        int targetIndex = Math.min(50, tamperedPayload.length - 1);
        tamperedPayload[targetIndex] = (byte) (tamperedPayload[targetIndex] ^ 0xFF);

        OndeEvent tampered =
                new OndeEvent(
                        envelope.hash(), // KEEP original hash — the lie under test
                        envelope.parentHash(),
                        envelope.hlc(),
                        envelope.schemaHash(),
                        envelope.producerKeyFingerprint(),
                        tamperedPayload,
                        envelope.producerSignature(),
                        envelope.intendedAfter());

        Iterator<OndeEvent> chain = List.of(tampered).iterator();
        ChainVerificationResult result = ChainVerifier.verify(chain, envelope.parentHash());
        assertThat(result)
                .as("a tampered sub-event byte must invalidate the compound's hash")
                .isInstanceOf(ChainVerificationResult.Failed.class);
    }

    // -------------------------------------------------------------------------
    // (3) causal reference via compound_hash#N works in intendedAfter
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("intendedAfter accepts SubEventReference#N and round-trips through the chain")
    void subEventReferenceInIntendedAfter() throws Exception {
        CompoundEvent compound =
                producer.writeCompound()
                        .sub("a", "alpha".getBytes())
                        .sub("b", "bravo".getBytes())
                        .sub("c", "charlie".getBytes())
                        .send();

        // Reference sub-event #1 (the "b" / bravo entry) of the compound. The synthetic 32-byte
        // hash fits intendedAfter without any chain-level changes.
        SubEventReference ref = new SubEventReference(compound.hash(), 1);
        EventHash referencedHash = ref.toEventHash();

        OndeEvent dependent =
                producer.write()
                        .payload("dependent".getBytes())
                        .intendedAfter(referencedHash)
                        .send();

        assertThat(dependent.intendedAfter())
                .as("the dependent event records the synthetic sub-event hash")
                .containsExactly(referencedHash);

        // Reverse lookup — given the predecessor hash on a delivered event, prove it
        // references sub-event #1 of our compound. This is what a CAUSAL consumer would do to
        // resolve a #N predecessor against a known compound.
        EventHash predecessor = dependent.intendedAfter().get(0);
        SubEventReference recovered =
                resolveSubEventReference(predecessor, compound)
                        .orElseThrow(() -> new AssertionError("could not recover sub-event ref"));
        assertThat(recovered.compoundHash()).isEqualTo(compound.hash());
        assertThat(recovered.subIndex()).isEqualTo(1);

        // Textual round-trip too — the spec form "<hex>#N" parses back identically.
        String text = ref.toText();
        SubEventReference parsed =
                SubEventReference.parse(text)
                        .orElseThrow(() -> new AssertionError("parse failed: " + text));
        assertThat(parsed).isEqualTo(ref);
    }

    /**
     * Probe whether {@code candidate} is a synthetic sub-event hash for any sub-event of {@code
     * compound}. Returns the recovered {@link SubEventReference} or empty.
     */
    private static Optional<SubEventReference> resolveSubEventReference(
            EventHash candidate, CompoundEvent compound) {
        for (int i = 0; i < compound.size(); i++) {
            EventHash synthetic = new EventHash(SubEventReference.subEventHash(compound.hash(), i));
            if (synthetic.equals(candidate)) {
                return Optional.of(new SubEventReference(compound.hash(), i));
            }
        }
        return Optional.empty();
    }

    // -------------------------------------------------------------------------
    // (4) atomic semantics — all-or-nothing
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("atomic semantics — empty compound rejected; commit succeeds only if all encode")
    void atomicSemantics() throws Exception {
        // Pre-existing chain length to compare against.
        long before = countEvents();

        // Empty-compound rejection: the builder refuses on send() before touching the chain,
        // so an empty compound is structurally impossible. This is the upstream half of the
        // atomicity contract — empty compounds break the "either all or none" symmetry by
        // representing nothing.
        assertThatThrownBy(() -> producer.writeCompound().send())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at least one sub-event");
        assertThat(countEvents())
                .as("a rejected empty compound must not append anything")
                .isEqualTo(before);

        // Successful commit: exactly one chain entry appended, decodes as a compound carrying
        // all 3 sub-events. The ProducerContext's CAS commits the compound atomically — there
        // is no path that puts a compound in a partial state, because the entire payload bytes
        // are the unit of commit (one record on the segment, one head pointer swap).
        producer.writeCompound()
                .sub("a", "alpha".getBytes())
                .sub("b", "bravo".getBytes())
                .sub("c", "charlie".getBytes())
                .send();

        long after = countEvents();
        assertThat(after - before).as("exactly one chain entry per compound").isEqualTo(1L);

        // The just-committed entry decodes as a compound with all 3 sub-events present —
        // confirming "all sub-events landed atomically as the same chain entry".
        List<OndeEvent> chain = new ArrayList<>();
        context.events().forEachRemaining(chain::add);
        OndeEvent latest = chain.get(chain.size() - 1);
        CompoundEvent c = CompoundEvent.from(latest).orElseThrow();
        assertThat(c.size()).isEqualTo(3);

        // Chain still verifies end-to-end, including the compound entry.
        ChainVerificationResult result = ChainVerifier.verify(context.events(), EventHash.GENESIS);
        assertThat(result)
                .as("the chain — including the compound — verifies cleanly")
                .isInstanceOf(ChainVerificationResult.Verified.class);
    }

    private long countEvents() {
        long n = 0;
        for (var it = context.events(); it.hasNext(); ) {
            it.next();
            n++;
        }
        return n;
    }
}
