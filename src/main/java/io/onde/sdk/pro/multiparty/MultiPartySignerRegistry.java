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

import io.onde.sdk.multiparty.MultiPartyEventSigner;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Mutable registry mapping a string alias (from the {@code @OndeProducer.coSigners} or
 * {@code thresholdSigners} attribute) to a {@link MultiPartyEventSigner}. Used by the annotation
 * runtime to resolve signer aliases at invoke time (D49.7).
 *
 * <p>Thread-safety: registration is one-shot at startup; lookup is concurrent-safe via the
 * underlying {@link java.util.concurrent.ConcurrentHashMap}-equivalent contract is NOT provided —
 * callers MUST register all signers before any annotated method is invoked. Fail-fast: lookups for
 * unknown aliases throw {@link MultiPartyTimeoutException} so callers can distinguish missing-
 * signer (config bug) from signature-failure (runtime).
 */
public final class MultiPartySignerRegistry {

    private final Map<String, MultiPartyEventSigner> signersByAlias = new HashMap<>();

    /** Register a signer under the given alias. Throws if the alias is already registered. */
    public synchronized void register(String alias, MultiPartyEventSigner signer) {
        Objects.requireNonNull(alias, "alias");
        Objects.requireNonNull(signer, "signer");
        if (signersByAlias.containsKey(alias)) {
            throw new IllegalStateException(
                    "MultiPartyEventSigner already registered under alias: " + alias);
        }
        signersByAlias.put(alias, signer);
    }

    /** Resolve a signer by alias. Throws {@link MultiPartyTimeoutException} if unknown. */
    public MultiPartyEventSigner require(String alias) {
        MultiPartyEventSigner s = signersByAlias.get(Objects.requireNonNull(alias, "alias"));
        if (s == null) {
            throw new MultiPartyTimeoutException(
                    "No MultiPartyEventSigner registered under alias '" + alias + "'");
        }
        return s;
    }

    /** Snapshot of registered aliases (for diagnostics / Spring auto-config). */
    public synchronized Map<String, MultiPartyEventSigner> registered() {
        return Collections.unmodifiableMap(new HashMap<>(signersByAlias));
    }

    /** Number of signers registered. */
    public synchronized int size() {
        return signersByAlias.size();
    }
}
