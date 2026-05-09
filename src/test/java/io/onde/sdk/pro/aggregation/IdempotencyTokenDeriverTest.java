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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

class IdempotencyTokenDeriverTest {

    @Test
    void deterministicAcrossInputOrderPermutations() throws Exception {
        byte[] a = digest("a");
        byte[] b = digest("b");
        byte[] c = digest("c");

        byte[] token1 = IdempotencyTokenDeriver.derive(List.of(a, b, c));
        byte[] token2 = IdempotencyTokenDeriver.derive(List.of(c, a, b));
        byte[] token3 = IdempotencyTokenDeriver.derive(List.of(b, c, a));
        byte[] token4 = IdempotencyTokenDeriver.derive(List.of(c, b, a));

        assertThat(token1).hasSize(IdempotencyTokenDeriver.HASH_LENGTH);
        assertThat(token2).containsExactly(token1);
        assertThat(token3).containsExactly(token1);
        assertThat(token4).containsExactly(token1);
    }

    @Test
    void matchesRawSpecExampleTwoInput() throws Exception {
        // v2.3 §T12 example: token = SHA-256(sorted(input_a, input_b)) for two inputs.
        byte[] inputA = digest("alpha");
        byte[] inputB = digest("beta");

        byte[] token = IdempotencyTokenDeriver.derive(List.of(inputA, inputB));

        // Compute the expected directly: lex-sort then SHA-256 the concatenation.
        List<byte[]> sorted = new java.util.ArrayList<>(List.of(inputA, inputB));
        sorted.sort(Arrays::compareUnsigned);
        MessageDigest expected = MessageDigest.getInstance("SHA-256");
        for (byte[] h : sorted) {
            expected.update(h);
        }
        assertThat(token).containsExactly(expected.digest());
    }

    @Test
    void singleInputProducesSha256OfThatInput() throws Exception {
        byte[] only = digest("only");
        byte[] token = IdempotencyTokenDeriver.derive(List.of(only));
        // SHA-256 of a single 32-byte value (no preimage manipulation needed).
        byte[] expected = MessageDigest.getInstance("SHA-256").digest(only);
        assertThat(token).containsExactly(expected);
    }

    @Test
    void rejectsEmptyList() {
        assertThatThrownBy(() -> IdempotencyTokenDeriver.derive(Collections.emptyList()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be empty");
    }

    @Test
    void rejectsNullList() {
        assertThatThrownBy(() -> IdempotencyTokenDeriver.derive(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("inputHashes");
    }

    @Test
    void rejectsNullElement() throws Exception {
        java.util.List<byte[]> withNull = new java.util.ArrayList<>();
        withNull.add(digest("x"));
        withNull.add(null);
        assertThatThrownBy(() -> IdempotencyTokenDeriver.derive(withNull))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("inputHashes[1]");
    }

    @Test
    void rejectsWrongLengthHash() {
        assertThatThrownBy(() -> IdempotencyTokenDeriver.derive(List.of(new byte[16])))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("32 bytes");
    }

    @Test
    void doesNotMutateCallerList() throws Exception {
        byte[] a = digest("a");
        byte[] b = digest("b");
        byte[] c = digest("c");
        // intentionally not in lex order
        java.util.List<byte[]> caller = new java.util.ArrayList<>(List.of(c, a, b));
        java.util.List<byte[]> snapshot = new java.util.ArrayList<>(caller);
        IdempotencyTokenDeriver.derive(caller);
        assertThat(caller).containsExactlyElementsOf(snapshot);
    }

    private static byte[] digest(String s) throws Exception {
        return MessageDigest.getInstance("SHA-256").digest(s.getBytes());
    }
}
