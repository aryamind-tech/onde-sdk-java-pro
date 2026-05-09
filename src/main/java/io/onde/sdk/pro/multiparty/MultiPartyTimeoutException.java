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

/**
 * Thrown by the multi-party annotation runtime (D49.7) when a required signer is not registered
 * (synchronous case) or when a configured TTL elapses without all required signatures arriving
 * (async case, deferred to a future release). For v0.1.0 the only path that throws is the
 * synchronous "alias not registered" case — all signatures are collected in-process before the
 * call returns.
 */
public class MultiPartyTimeoutException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public MultiPartyTimeoutException(String message) {
        super(message);
    }

    public MultiPartyTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}
