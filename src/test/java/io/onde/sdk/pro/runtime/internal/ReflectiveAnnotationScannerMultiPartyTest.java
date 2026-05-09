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
package io.onde.sdk.pro.runtime.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.sdk.annotations.OndeProducer;
import io.onde.sdk.pro.runtime.AnnotatedMethod;
import java.util.List;
import org.junit.jupiter.api.Test;

class ReflectiveAnnotationScannerMultiPartyTest {

    static final class CoSignerHolder {
        @OndeProducer(coSigners = {"reviewer-key", "supervisor-key"})
        public void approve() {}
    }

    static final class ThresholdHolder {
        @OndeProducer(
                thresholdSigners = {"member-1", "member-2", "member-3", "member-4"},
                thresholdRequired = 3)
        public void boardDecision() {}
    }

    static final class BothHolder {
        @OndeProducer(coSigners = {"a"}, thresholdSigners = {"b"})
        public void invalid() {}
    }

    static final class BadThresholdHolder {
        @OndeProducer(thresholdSigners = {"a"}, thresholdRequired = 99)
        public void invalid() {}
    }

    static final class PlainHolder {
        @OndeProducer
        public void single() {}
    }

    @Test
    void coSignersScanned() {
        List<AnnotatedMethod> ms = ReflectiveAnnotationScanner.scan(CoSignerHolder.class);
        assertThat(ms).hasSize(1);
        AnnotatedMethod m = ms.get(0);
        assertThat(m.isMultiParty()).isTrue();
        assertThat(m.coSignerAliases()).containsExactly("reviewer-key", "supervisor-key");
        assertThat(m.thresholdRequired()).isEqualTo(0);
    }

    @Test
    void thresholdSignersScanned() {
        List<AnnotatedMethod> ms = ReflectiveAnnotationScanner.scan(ThresholdHolder.class);
        assertThat(ms).hasSize(1);
        AnnotatedMethod m = ms.get(0);
        assertThat(m.isMultiParty()).isTrue();
        assertThat(m.coSignerAliases())
                .containsExactly("member-1", "member-2", "member-3", "member-4");
        assertThat(m.thresholdRequired()).isEqualTo(3);
    }

    @Test
    void bothCoSignersAndThresholdRejected() {
        assertThatThrownBy(() -> ReflectiveAnnotationScanner.scan(BothHolder.class))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("mutually exclusive");
    }

    @Test
    void badThresholdRejected() {
        assertThatThrownBy(() -> ReflectiveAnnotationScanner.scan(BadThresholdHolder.class))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("thresholdRequired");
    }

    @Test
    void plainProducerIsNotMultiParty() {
        List<AnnotatedMethod> ms = ReflectiveAnnotationScanner.scan(PlainHolder.class);
        assertThat(ms).hasSize(1);
        AnnotatedMethod m = ms.get(0);
        assertThat(m.isMultiParty()).isFalse();
        assertThat(m.coSignerAliases()).isEmpty();
        assertThat(m.thresholdRequired()).isEqualTo(0);
    }
}
