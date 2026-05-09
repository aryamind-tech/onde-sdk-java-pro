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

import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.aggregation.DeduplicationIndex;
import io.onde.sdk.aggregation.DeduplicationIndexException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.OptimisticTransactionDB;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.Status;
import org.rocksdb.Transaction;
import org.rocksdb.WriteOptions;

/**
 * SDK-only {@link DeduplicationIndex} implementation backed by a standalone embedded RocksDB
 * instance the SDK manages itself (D44.4). Used in deployments where the producer is not
 * connected to Onde Store and therefore has no shared CasStore — the embedded variant gives the
 * aggregation runtime exactly-once semantics without requiring a Store deployment.
 *
 * <h2>Storage</h2>
 *
 * <p>Single-column-family {@link OptimisticTransactionDB}. Each token is a 32-byte key; each
 * value is the resulting output event's 32-byte chain hash. WAL is enabled by default so an
 * abrupt JVM exit doesn't lose acknowledged inserts. Per-write fsync is NOT enabled by default;
 * callers needing durability stronger than RocksDB's default WAL flush should call
 * {@link #flush()} after critical writes.
 *
 * <h2>Atomicity</h2>
 *
 * <p>{@link #lookupOrInsert} is implemented as a RocksDB transaction: {@code getForUpdate}
 * acquires the row lock; if a value already exists we return it; otherwise we put the new mapping
 * and commit. The same primitive backs Onde Store's {@code cf_dedup} — interface-level behaviour
 * is identical between the two implementations.
 *
 * <h2>Recovery</h2>
 *
 * <p>If the on-disk DB is missing or corrupted (e.g. operator deleted the directory), the SDK
 * opens a fresh empty DB and the producer's startup code calls
 * {@link #rebuildFromChain(Iterable)} with the producer's full chain to repopulate. The producer
 * derives each output event's idempotency token from its {@code intended_after} list per D44.3.
 */
public final class EmbeddedDeduplicationIndex implements DeduplicationIndex, AutoCloseable {

    static {
        // Loads the bundled native shared library once per JVM. Idempotent.
        RocksDB.loadLibrary();
    }

    private final OptimisticTransactionDB db;
    private final DBOptions dbOptions;
    private final ColumnFamilyOptions cfOptions;
    private final ColumnFamilyHandle defaultCf;
    private final WriteOptions writeOptions;
    private final ReadOptions readOptions;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * Open (or create) the embedded dedup index at {@code dbPath}. The directory is created if
     * missing. Caller owns lifecycle — must {@link #close()} when done.
     */
    public EmbeddedDeduplicationIndex(Path dbPath) {
        Objects.requireNonNull(dbPath, "dbPath");
        try {
            Files.createDirectories(dbPath);
        } catch (IOException e) {
            throw new DeduplicationIndexException(
                    "Cannot create embedded dedup index directory " + dbPath, e);
        }
        this.dbOptions =
                new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true);
        this.cfOptions = new ColumnFamilyOptions();
        // OptimisticTransactionDB.getForUpdate without an explicit CF handle requires the default
        // CF to be exposed; the multi-CF open path is the only way to get a usable handle.
        List<ColumnFamilyDescriptor> descriptors =
                List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, cfOptions));
        List<ColumnFamilyHandle> handles = new ArrayList<>(descriptors.size());
        OptimisticTransactionDB opened;
        try {
            opened =
                    OptimisticTransactionDB.open(
                            dbOptions, dbPath.toString(), descriptors, handles);
        } catch (RocksDBException e) {
            this.dbOptions.close();
            this.cfOptions.close();
            throw new DeduplicationIndexException(
                    "Cannot open embedded dedup index at " + dbPath, e);
        }
        this.db = opened;
        this.defaultCf = handles.get(0);
        this.writeOptions = new WriteOptions();
        this.readOptions = new ReadOptions();
    }

    @Override
    public byte[] lookupOrInsert(byte[] idempotencyToken, byte[] outputHash) {
        ensureOpen();
        Objects.requireNonNull(idempotencyToken, "idempotencyToken");
        Objects.requireNonNull(outputHash, "outputHash");
        if (idempotencyToken.length == 0) {
            throw new IllegalArgumentException("idempotencyToken must not be empty");
        }
        if (outputHash.length != IdempotencyTokenDeriver.HASH_LENGTH) {
            throw new IllegalArgumentException(
                    "outputHash must be "
                            + IdempotencyTokenDeriver.HASH_LENGTH
                            + " bytes, got "
                            + outputHash.length);
        }
        byte[] tokenCopy = idempotencyToken.clone();

        // Retry-on-conflict loop. OptimisticTransactionDB's contract is:
        //   - getForUpdate acquires a logical row lock.
        //   - commit detects concurrent writes and throws a "Busy" status that we treat as
        //     conflict and retry. Empirically rare on a single-writer aggregator path; the loop
        //     covers the multi-writer case for completeness.
        while (true) {
            try (Transaction tx = db.beginTransaction(writeOptions)) {
                byte[] existing =
                        tx.getForUpdate(readOptions, defaultCf, tokenCopy, /* exclusive= */ true);
                if (existing != null) {
                    tx.rollback();
                    return existing;
                }
                tx.put(defaultCf, tokenCopy, outputHash);
                try {
                    tx.commit();
                    return outputHash;
                } catch (RocksDBException e) {
                    if (isConflict(e)) {
                        // Concurrent winner inserted between our getForUpdate and our commit.
                        // Loop — the next getForUpdate will see the existing entry.
                        continue;
                    }
                    throw new DeduplicationIndexException(
                            "embedded dedup index commit failed", e);
                }
            } catch (RocksDBException e) {
                throw new DeduplicationIndexException("embedded dedup index lookup failed", e);
            }
        }
    }

    @Override
    public void rebuildFromChain(Iterable<OndeEvent> aggregationOutputs) {
        Objects.requireNonNull(aggregationOutputs, "aggregationOutputs");
        ensureOpen();
        for (OndeEvent ev : aggregationOutputs) {
            if (ev == null) {
                continue;
            }
            // Skip events that are not aggregation outputs — defined as events with a non-empty
            // intended_after list. Pure pass-through: a chain may contain non-aggregation events
            // and the rebuild must not falsely register them.
            if (ev.intendedAfter().isEmpty()) {
                continue;
            }
            java.util.List<byte[]> hashes =
                    new java.util.ArrayList<>(ev.intendedAfter().size());
            for (var hash : ev.intendedAfter()) {
                hashes.add(hash.toByteArray());
            }
            byte[] token = IdempotencyTokenDeriver.derive(hashes);
            byte[] outputHash = ev.hash().toByteArray();
            // lookupOrInsert is idempotent — re-inserting the same token with the same hash is a
            // no-op. If the on-disk index has a DIFFERENT hash for the same token (corruption),
            // we silently keep the on-disk value; chain replay never overwrites.
            lookupOrInsert(token, outputHash);
        }
    }

    /** fsync the WAL. Use after critical writes if the default RocksDB durability is too loose. */
    public void flush() {
        ensureOpen();
        try {
            db.flushWal(/* sync= */ true);
        } catch (RocksDBException e) {
            throw new DeduplicationIndexException("flushWal failed", e);
        }
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            readOptions.close();
            writeOptions.close();
            defaultCf.close();
            db.close();
            cfOptions.close();
            dbOptions.close();
        }
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("EmbeddedDeduplicationIndex is closed");
        }
    }

    private static boolean isConflict(RocksDBException e) {
        Status s = e.getStatus();
        return s != null && s.getCode() == Status.Code.Busy;
    }
}
