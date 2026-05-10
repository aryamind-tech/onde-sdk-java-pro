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

import io.onde.protocol.codec.OndeEventCodec;
import io.onde.protocol.event.OndeEvent;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;

/**
 * Durable store for the Aggregation Producer's per-window partial join state (T11/T12). Each record
 * represents one in-flight aggregation: the events received so far for a given correlation key.
 * Backed by a dedicated RocksDB instance with the {@code cf_aggregation_partial} column family so
 * partial state survives crashes — on restart the {@link AggregationProducerProcessor} iterates
 * this store, finds windows that have collected all inputs, and re-invokes the user handler. The
 * producer's dedup index then absorbs any duplicate output write.
 *
 * <p>RocksDB requires both the default column family AND the application's column families to be
 * opened together. We open both, expose only the aggregation-partial CF for I/O, and close both
 * cleanly on {@link #close()}.
 *
 * <h2>Two codecs, one source of truth (post-09.07.1.3, F-18 closure)</h2>
 *
 * <p>The on-disk checkpoint format here is INTENTIONALLY DIFFERENT from the on-chain {@code
 * aggregation.partial} lifecycle event format:
 *
 * <ul>
 *   <li><b>Internal codec ({@link OndeEventCodec}-based, this class).</b> Versioned binary format
 *       (version byte, UTF-counted strings, length-prefixed full {@link
 *       io.onde.protocol.event.OndeEvent} bodies via {@link OndeEventCodec}). Backward-compat
 *       sensitive — format version 1, MUST NOT change without a migration path. Optimised for
 *       in-process recovery: a restart replays this directly to reconstruct {@link PartialState}.
 *   <li><b>On-chain codec ({@link io.onde.protocol.lifecycle.AggregationPartialCodec}, used by
 *       {@link DefaultPartialAggregationEmitter}).</b> Public {@code AggregationPartial} proto
 *       (D44.5). Fired ONCE per checkpoint, AFTER the {@link #put(PartialState)} above returns
 *       (D44.8). The proto's {@code partial_state} field carries the same internal-codec bytes
 *       this class produces (via {@link #encodeForTest(PartialState)}) so a verifier reading the
 *       lifecycle event reconstructs the same {@link PartialState} the producer checkpointed —
 *       one source of truth, two transport layers.
 * </ul>
 *
 * <p>Lifecycle emission failures NEVER block checkpoint persistence (D44.8: emit is observation,
 * checkpoint is durability). Replay re-emission is byte-identical to the original on the {@code
 * AggregationPartial} proto payload (D44.9), powered by {@link PartialState#foldedInputHashes()}
 * supplying a deterministic {@code received_hash} on the {@link
 * AggregationProducerProcessor#recover()} path.
 */
public final class PartialAggregationStore implements AutoCloseable {

    /** Column-family name for partial aggregation state (per the prompt). */
    public static final String CF_AGGREGATION_PARTIAL = "cf_aggregation_partial";

    private static final byte VALUE_FORMAT_VERSION = 1;

    static {
        // Native library load is idempotent; safe to call from any classloader at any time.
        RocksDB.loadLibrary();
    }

    private final RocksDB db;
    private final ColumnFamilyHandle defaultCf;
    private final ColumnFamilyHandle partialCf;
    private final DBOptions dbOptions;
    private final ColumnFamilyOptions cfOptions;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * Open (or create) the partial-state RocksDB at {@code dir}. {@code dir} is created if missing.
     * Two column families are opened: the mandatory {@code default} family (RocksDB requires it on
     * every open), and {@code cf_aggregation_partial}.
     */
    public PartialAggregationStore(Path dir) throws IOException {
        Objects.requireNonNull(dir, "dir");
        Files.createDirectories(dir);

        this.cfOptions = new ColumnFamilyOptions();
        List<ColumnFamilyDescriptor> descriptors =
                List.of(
                        new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_AGGREGATION_PARTIAL.getBytes(StandardCharsets.UTF_8),
                                cfOptions));
        List<ColumnFamilyHandle> handles = new ArrayList<>(2);
        this.dbOptions =
                new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true);
        try {
            this.db = RocksDB.open(dbOptions, dir.toString(), descriptors, handles);
        } catch (RocksDBException e) {
            cfOptions.close();
            dbOptions.close();
            throw new IOException("failed to open partial-state RocksDB at " + dir, e);
        }
        this.defaultCf = handles.get(0);
        this.partialCf = handles.get(1);
    }

    /**
     * Persist {@code state} under {@code state.correlationKey()}. Subsequent {@link #get(String)}
     * calls in this or future processes return the same content. The write is synchronous against
     * the OS buffer; durability against a hard crash relies on RocksDB's default WAL semantics,
     * which is sufficient for the join-state recovery contract.
     */
    public void put(PartialState state) {
        ensureOpen();
        Objects.requireNonNull(state, "state");
        try {
            db.put(
                    partialCf,
                    state.correlationKey().getBytes(StandardCharsets.UTF_8),
                    encode(state));
        } catch (RocksDBException e) {
            throw new UncheckedIOException(
                    new IOException(
                            "failed to write partial state for "
                                    + state.correlationKey()
                                    + ": "
                                    + e.getMessage(),
                            e));
        }
    }

    /** Look up the partial state for a correlation key, if any. */
    public Optional<PartialState> get(String correlationKey) {
        ensureOpen();
        Objects.requireNonNull(correlationKey, "correlationKey");
        byte[] value;
        try {
            value = db.get(partialCf, correlationKey.getBytes(StandardCharsets.UTF_8));
        } catch (RocksDBException e) {
            throw new UncheckedIOException(
                    new IOException(
                            "failed to read partial state for "
                                    + correlationKey
                                    + ": "
                                    + e.getMessage(),
                            e));
        }
        if (value == null) {
            return Optional.empty();
        }
        return Optional.of(decode(correlationKey, value));
    }

    /** Remove the partial state for a correlation key (called once the window completes). */
    public void remove(String correlationKey) {
        ensureOpen();
        Objects.requireNonNull(correlationKey, "correlationKey");
        try {
            db.delete(partialCf, correlationKey.getBytes(StandardCharsets.UTF_8));
        } catch (RocksDBException e) {
            throw new UncheckedIOException(
                    new IOException(
                            "failed to delete partial state for "
                                    + correlationKey
                                    + ": "
                                    + e.getMessage(),
                            e));
        }
    }

    /** Snapshot of every partial state currently in the store — used during crash recovery. */
    public List<PartialState> all() {
        ensureOpen();
        List<PartialState> out = new ArrayList<>();
        try (RocksIterator it = db.newIterator(partialCf)) {
            for (it.seekToFirst(); it.isValid(); it.next()) {
                String key = new String(it.key(), StandardCharsets.UTF_8);
                out.add(decode(key, it.value()));
            }
        }
        return out;
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        // Closing order matters: column-family handles before the DB; DB before the options.
        partialCf.close();
        defaultCf.close();
        db.close();
        cfOptions.close();
        dbOptions.close();
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("PartialAggregationStore is closed");
        }
    }

    // -------------------------------------------------------------------------
    // Codec
    // -------------------------------------------------------------------------

    static byte[] encode(PartialState state) {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
                DataOutputStream dos = new DataOutputStream(baos)) {
            dos.writeByte(VALUE_FORMAT_VERSION);
            dos.writeInt(state.received().size());
            for (Map.Entry<String, OndeEvent> e : state.received().entrySet()) {
                dos.writeUTF(e.getKey());
                byte[] body = OndeEventCodec.encode(e.getValue());
                dos.writeInt(body.length);
                dos.write(body);
            }
            dos.flush();
            return baos.toByteArray();
        } catch (IOException ioe) {
            throw new UncheckedIOException(ioe);
        }
    }

    static PartialState decode(String correlationKey, byte[] data) {
        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data))) {
            byte version = dis.readByte();
            if (version != VALUE_FORMAT_VERSION) {
                throw new IOException(
                        "unsupported partial-state format version: "
                                + version
                                + " (this build expects "
                                + VALUE_FORMAT_VERSION
                                + ")");
            }
            int count = dis.readInt();
            Map<String, OndeEvent> received = new LinkedHashMap<>(count);
            for (int i = 0; i < count; i++) {
                String name = dis.readUTF();
                int len = dis.readInt();
                byte[] body = new byte[len];
                dis.readFully(body);
                OndeEvent event = OndeEventCodec.decode(body);
                received.put(name, event);
            }
            return new PartialState(correlationKey, received);
        } catch (IOException ioe) {
            throw new UncheckedIOException(ioe);
        }
    }

    /** Test-visible — assert the codec round-trips. */
    static byte[] encodeForTest(PartialState s) {
        return encode(s);
    }

    /** Test-visible — feed bytes back through decode. */
    static PartialState decodeForTest(String correlationKey, byte[] data) {
        return decode(correlationKey, Arrays.copyOf(data, data.length));
    }
}
