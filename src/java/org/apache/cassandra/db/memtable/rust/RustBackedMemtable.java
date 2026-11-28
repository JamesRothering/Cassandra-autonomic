/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.memtable.rust;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.memory.MemtableAllocator;

/**
 * A {@link Memtable} whose partitions live in Rust ({@code native/memtable-rs}, the arena implementation), for tables
 * of the shape it supports. Opt-in only: a table uses it only if its {@code memtable} option names a configuration
 * with this class, for example
 * <pre>
 * memtable:
 *   configurations:
 *     rust:
 *       class_name: org.apache.cassandra.db.memtable.rust.RustBackedMemtable
 *       parameters:
 *         library: /absolute/path/to/libmemtable_jni.so   # or -Dcassandra.rust_memtable.library=...
 *         shards: 256                                      # optional
 * </pre>
 * and {@code CREATE TABLE ... WITH memtable = 'rust'}.
 * <p>
 * <b>Supported:</b> tables without static columns, complex (non-frozen collection or UDT) columns, counters or
 * secondary indexes; writes of regular cells (live, expiring, tombstones), row liveness (including TTL), row
 * deletions and partition deletions. <b>Refused, loudly:</b> such tables when created or altered
 * ({@link Factory#validateTable}), and before it reaches the commit log any write that carries a range tombstone, a
 * static row, a complex column or a counter, or targets a table with indexes ({@link Factory#validateUpdate}).
 * {@link #put} checks the same again (it is reached by paths that bypass the pre-commit-log check, such as commit log
 * replay of a table whose configuration was remapped).
 * <p>
 * Reads decode Rust's records into a {@link PartitionUpdate} per partition and let it apply the slices, column
 * filter and reversal, so the read semantics are Cassandra's own. A single slice is pushed down to Rust. Range reads
 * and flushes use a scan in Rust that walks the shards in key order.
 * <p>
 * Memory: the bytes Rust allocates are recorded in this memtable's allocator, in the off-heap sub-pool if the
 * configured allocation type has one and in the on-heap sub-pool otherwise ({@code heap_buffers}), so the usual
 * flush triggers and limits see them.
 * <p>
 * Not provided: the {@code colUpdateTimeDelta} that {@link #put} returns for the column-update-time metric (always
 * {@link Long#MAX_VALUE}, which the metric ignores), streaming from the memtable, and {@link #lastToken}.
 * {@link #getLiveDataSize} sums the sizes of the updates written, so it overstates the live size of a memtable whose
 * rows were overwritten.
 */
public final class RustBackedMemtable extends AbstractAllocatorMemtable
{
    private static final Logger logger = LoggerFactory.getLogger(RustBackedMemtable.class);

    public static final String LIBRARY_PARAMETER = "library";
    public static final String SHARDS_PARAMETER = "shards";
    /** Spike 1 measured that 16 shards did not scale with 4 writers and 1024 did; 256 is a middle. */
    public static final int DEFAULT_SHARDS = 256;

    private static final ThreadLocal<DataOutputBuffer> REQUEST = ThreadLocal.withInitial(() -> new DataOutputBuffer(4096));

    private final RustMemtable rust;
    private final MemtableAllocator.SubAllocator accounting;
    private final ColumnDictionary columns = new ColumnDictionary();
    private final AtomicLong liveDataSize = new AtomicLong();
    /** Scans that may still hold the Rust memtable alive; closed by {@link #discard} if their reader did not. */
    private final Set<RustMemtable.FlushIterator> openScans = ConcurrentHashMap.newKeySet();
    private volatile boolean switchedOut;
    private volatile boolean discarded;

    private RustBackedMemtable(AtomicReference<CommitLogPosition> commitLogLowerBound, TableMetadataRef metadataRef, Owner owner, int shards)
    {
        super(commitLogLowerBound, metadataRef, owner);
        TableMetadata table = metadataRef.get();
        String unsupported = Factory.unsupportedShape(table);
        if (unsupported != null)
            logger.error("Table {} uses {}, which the Rust memtable does not support; every write to it will be refused. " +
                         "ALTER TABLE {} WITH memtable = 'default' to use the default memtable.", table, unsupported, table);
        this.rust = RustMemtable.create(RustMemtable.Kind.ARENA, RustMemtable.tokenBoundaries(table.partitioner, shards));
        this.accounting = MEMORY_POOL.offHeap.limit > 0 ? allocator.offHeap() : allocator.onHeap();
    }

    public static Factory factory(Map<String, String> parameters)
    {
        String library = parameters.remove(LIBRARY_PARAMETER);
        String shardsValue = parameters.remove(SHARDS_PARAMETER);
        int shards;
        try
        {
            shards = shardsValue == null ? DEFAULT_SHARDS : Integer.parseInt(shardsValue);
        }
        catch (NumberFormatException e)
        {
            throw new ConfigurationException("Rust memtable parameter 'shards' must be an integer, got " + shardsValue);
        }
        if (shards < 1 || shards > (1 << 16))
            throw new ConfigurationException("Rust memtable parameter 'shards' must be between 1 and 65536, got " + shards);
        try
        {
            NativeMemtable.ensureLoaded(library);
        }
        catch (IllegalStateException | UnsatisfiedLinkError e)
        {
            throw new ConfigurationException("Cannot load the Rust memtable library: " + e.getMessage(), e);
        }
        logger.info("Rust memtable factory: {} shards, library {}", shards, NativeMemtable.loadedPath());
        return new Factory(library, shards);
    }

    /** Creates Rust-backed memtables; value-equal per configuration, as {@link #shouldSwitch} compares factories. */
    public static final class Factory implements Memtable.Factory
    {
        private final String library;
        private final int shards;

        private Factory(String library, int shards)
        {
            this.library = library;
            this.shards = shards;
        }

        @Override
        public Memtable create(AtomicReference<CommitLogPosition> commitLogLowerBound, TableMetadataRef metadataRef, Owner owner)
        {
            return new RustBackedMemtable(commitLogLowerBound, metadataRef, owner, shards);
        }

        /** What of the table's shape the Rust memtable cannot hold, or null. */
        static String unsupportedShape(TableMetadata table)
        {
            if (table.isCounter())
                return "counters";
            if (table.hasStaticColumns())
                return "static columns";
            for (ColumnMetadata column : table.regularColumns())
                if (column.isComplex())
                    return "the non-frozen collection or UDT column " + column.name;
            if (!table.indexes.isEmpty())
                return "secondary indexes";
            return null;
        }

        @Override
        public void validateTable(TableMetadata table)
        {
            String unsupported = unsupportedShape(table);
            if (unsupported != null)
                throw new ConfigurationException(String.format("Table %s uses %s, which the Rust memtable (memtable = '%s') does not support",
                                                               table, unsupported, table.params.memtable.configurationKey()));
        }

        @Override
        public void validateUpdate(PartitionUpdate update)
        {
            String unsupported = unsupportedContent(update);
            if (unsupported != null)
                throw new InvalidRequestException(String.format("Refused a write to %s: %s, which the Rust memtable (memtable = '%s') does not support",
                                                                update.metadata(), unsupported, update.metadata().params.memtable.configurationKey()));
        }

        /** Why the Rust memtable cannot hold the update, or null. */
        static String unsupportedContent(PartitionUpdate update)
        {
            String shape = unsupportedShape(update.metadata());
            if (shape != null)
                return "the table uses " + shape;
            if (update.deletionInfo().hasRanges())
                return "it carries a range tombstone";
            if (!update.staticRow().isEmpty())
                return "it carries a static row";
            if (update.columns().regulars.hasComplex())
                return "it carries a complex (collection or UDT) column";
            return null;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof Factory))
                return false;
            Factory that = (Factory) o;
            return shards == that.shards && Objects.equals(library, that.library);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(library, shards);
        }

        @Override
        public String toString()
        {
            return "RustBackedMemtable.Factory(shards=" + shards + ", library=" + library + ')';
        }
    }

    /**
     * Column ids for this memtable, assigned on first sight and never reused, so that an id keeps meaning the column
     * (as it was then) for the memtable's whole life, across schema changes that add or drop columns.
     */
    private static final class ColumnDictionary
    {
        private final Map<ColumnMetadata, Integer> ids = new ConcurrentHashMap<>();
        private volatile ColumnMetadata[] byId = new ColumnMetadata[0];

        int id(ColumnMetadata column)
        {
            Integer id = ids.get(column);
            return id != null ? id : assign(column);
        }

        private synchronized int assign(ColumnMetadata column)
        {
            Integer id = ids.get(column);
            if (id != null)
                return id;
            ColumnMetadata[] grown = java.util.Arrays.copyOf(byId, byId.length + 1);
            grown[byId.length] = column;
            // Publish the array before the id: a reader that sees the id finds the column.
            byId = grown;
            ids.put(column, grown.length - 1);
            return grown.length - 1;
        }

        ColumnMetadata column(int id)
        {
            ColumnMetadata[] columns = byId;
            if (id < 0 || id >= columns.length)
                throw new IllegalStateException("Rust memtable returned unknown column id " + id);
            return columns[id];
        }
    }

    @Override
    public long put(PartitionUpdate update, UpdateTransaction indexer, OpOrder.Group opGroup, boolean assumeMissing)
    {
        // Factory.validateUpdate refuses these before the commit log; this is the backstop for paths that bypass it.
        String unsupported = Factory.unsupportedContent(update);
        if (unsupported != null)
            throw new InvalidRequestException("Refused a write to " + update.metadata() + ": " + unsupported + ", which the Rust memtable does not support");
        if (indexer != UpdateTransaction.NO_OP)
            throw new InvalidRequestException("The Rust memtable does not support secondary indexes (" + update.metadata() + ')');

        DataOutputBuffer out = REQUEST.get();
        out.clear();
        try
        {
            PartitionRecords.write(out, update, columns::id);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        long allocated = rust.putRecord(out.getData(), out.getLength());
        if (allocated > 0)
            accounting.allocate(allocated);

        updateMin(minTimestamp, update.stats().minTimestamp);
        updateMin(minLocalDeletionTime, update.stats().minLocalDeletionTime);
        liveDataSize.addAndGet(update.dataSize());
        columnsCollector.update(update.columns());
        statsCollector.update(update.stats());
        currentOperations.addAndGet(update.operationCount());
        return Long.MAX_VALUE;
    }

    /**
     * Decodes one record. {@code written} must be {@link #columnsCollector}'s value taken after the record was read:
     * the columns written to this memtable, which, like a Java memtable's partitions, may include columns since
     * dropped, so that every decoded cell's column is declared.
     */
    private PartitionUpdate decode(ByteBuffer record, RegularAndStaticColumns written)
    {
        return PartitionRecords.read(record, metadata(), initialComparator, columns::column, written);
    }

    @Override
    public UnfilteredRowIterator rowIterator(DecoratedKey key, Slices slices, ColumnFilter selectedColumns, boolean reversed, SSTableReadsListener listener)
    {
        ClusteringBound<?> start = null;
        ClusteringBound<?> end = null;
        if (slices.size() == 1)
        {
            Slice slice = slices.get(0);
            start = slice.start().isBottom() ? null : slice.start();
            end = slice.end().isTop() ? null : slice.end();
        }
        ByteBuffer record = rust.read(key, metadata(), start, end);
        if (record == null)
            return null;
        // The pushed-down slice only narrows what Rust returns; the partition applies the slices again, with the
        // column filter and the order, as Cassandra's own memtables do.
        return decode(record, columnsCollector.get()).unfilteredIterator(selectedColumns, slices, reversed);
    }

    @Override
    public UnfilteredRowIterator rowIterator(DecoratedKey key)
    {
        ByteBuffer record = rust.read(key);
        return record == null ? null : decode(record, columnsCollector.get()).unfilteredIterator();
    }

    private static byte[] comparable(PartitionPosition position)
    {
        if (position == null || position.isMinimum())
            return null;
        return ByteSourceInverse.readBytes(position.asComparableBytes(PartitionRecords.VERSION));
    }

    @Override
    public UnfilteredPartitionIterator partitionIterator(ColumnFilter columnFilter, DataRange dataRange, SSTableReadsListener readsListener)
    {
        AbstractBounds<PartitionPosition> keyRange = dataRange.keyRange();
        boolean isBound = keyRange instanceof Bounds;
        boolean includeLeft = isBound || keyRange instanceof IncludingExcludingBounds;
        boolean includeRight = isBound || keyRange instanceof Range;
        // As SkipListMemtable.getPartitionsSubMap: a minimum position on either side means unbounded.
        RustMemtable.FlushIterator scan = openScan(comparable(keyRange.left), includeLeft, comparable(keyRange.right), includeRight, false);
        TableMetadata table = metadata();
        return new AbstractUnfilteredPartitionIterator()
        {
            private final Decoded partitions = new Decoded(scan);

            @Override
            public TableMetadata metadata()
            {
                return table;
            }

            @Override
            public boolean hasNext()
            {
                return partitions.hasNext();
            }

            @Override
            public UnfilteredRowIterator next()
            {
                PartitionUpdate partition = partitions.next();
                ClusteringIndexFilter filter = dataRange.clusteringIndexFilter(partition.partitionKey());
                return filter.getUnfilteredRowIterator(columnFilter, partition);
            }

            @Override
            public void close()
            {
                partitions.close();
            }
        };
    }

    private RustMemtable.FlushIterator openScan(byte[] lower, boolean lowerInclusive, byte[] upper, boolean upperInclusive, boolean flush)
    {
        RustMemtable.FlushIterator scan = rust.openScan(lower, lowerInclusive, upper, upperInclusive, flush);
        openScans.add(scan);
        if (discarded)
        {
            closeScan(scan);
            throw new IllegalStateException("Rust memtable " + this + " was discarded");
        }
        return scan;
    }

    private void closeScan(RustMemtable.FlushIterator scan)
    {
        if (openScans.remove(scan))
            scan.close();
    }

    /** The partitions of a scan, decoded batch by batch; closes the scan at its end or on {@link #close}. */
    private final class Decoded implements Iterator<PartitionUpdate>, AutoCloseable
    {
        private final RustMemtable.FlushIterator scan;
        private final ArrayDeque<PartitionUpdate> batch = new ArrayDeque<>();
        private boolean done;

        Decoded(RustMemtable.FlushIterator scan)
        {
            this.scan = scan;
        }

        @Override
        public boolean hasNext()
        {
            while (batch.isEmpty() && !done)
            {
                ByteBuffer records = scan.nextBatch();
                if (records == null)
                {
                    close();
                    break;
                }
                RegularAndStaticColumns written = columnsCollector.get();
                while (records.hasRemaining())
                    batch.add(decode(records, written));
            }
            return !batch.isEmpty();
        }

        @Override
        public PartitionUpdate next()
        {
            if (!hasNext())
                throw new NoSuchElementException();
            return batch.poll();
        }

        @Override
        public void close()
        {
            if (!done)
            {
                done = true;
                closeScan(scan);
            }
        }
    }

    @Override
    public long partitionCount()
    {
        return rust.partitionCount();
    }

    @Override
    public boolean isClean()
    {
        return partitionCount() == 0;
    }

    @Override
    public long getLiveDataSize()
    {
        return liveDataSize.get();
    }

    @Override
    public boolean shouldSwitch(ColumnFamilyStore.FlushReason reason, TableMetadata latest)
    {
        // A schema change that makes the table unsupported switches to a memtable that refuses its writes loudly,
        // rather than keeping one that would fail only on some of them.
        if (reason == ColumnFamilyStore.FlushReason.SCHEMA_CHANGE && Factory.unsupportedShape(latest) != null)
            return true;
        return super.shouldSwitch(reason, latest);
    }

    @Override
    public void switchOut(OpOrder.Barrier writeBarrier, AtomicReference<CommitLogPosition> commitLogUpperBound)
    {
        super.switchOut(writeBarrier, commitLogUpperBound);
        switchedOut = true;
    }

    /**
     * Called by the flush after the write barrier has been awaited, so no write is in progress; freezes the Rust
     * memtable (any later write would be refused there) and returns the partitions in {@code [from, to)}.
     */
    @Override
    public FlushablePartitionSet<PartitionUpdate> getFlushSet(PartitionPosition from, PartitionPosition to)
    {
        if (!switchedOut)
            throw new UnsupportedOperationException("The Rust memtable flushes only switched-out memtables (streaming from the memtable is not supported)");
        rust.freeze();
        byte[] lower = comparable(from);
        byte[] upper = comparable(to);
        long[] counted;
        try (RustMemtable.FlushIterator count = rust.openScan(lower, true, upper, false, true))
        {
            counted = count.countRemaining();
        }
        long partitionCount = counted[0];
        // Rust counts the byte-comparable keys; take off the encoding's overhead per key, measured on an empty key.
        // An estimate (escaping of zero bytes is not subtracted), used only to size the sstable's structures.
        long overhead = ByteSourceInverse.readBytes(metadata().partitioner.decorateKey(ByteBufferUtil.EMPTY_BYTE_BUFFER)
                                                                          .asComparableBytes(PartitionRecords.VERSION)).length;
        long partitionKeysSize = Math.max(0, counted[1] - overhead * partitionCount);
        TableMetadata table = metadata();
        return new AbstractFlushablePartitionSet<PartitionUpdate>()
        {
            @Override
            public Memtable memtable()
            {
                return RustBackedMemtable.this;
            }

            @Override
            public PartitionPosition from()
            {
                return from;
            }

            @Override
            public PartitionPosition to()
            {
                return to;
            }

            @Override
            public long partitionCount()
            {
                return partitionCount;
            }

            @Override
            public long partitionKeysSize()
            {
                return partitionKeysSize;
            }

            @Override
            public TableMetadata metadata()
            {
                return table;
            }

            @Override
            public Iterator<PartitionUpdate> iterator()
            {
                return new Decoded(openScan(lower, true, upper, false, true));
            }
        };
    }

    @Override
    public void discard()
    {
        discarded = true;
        List<RustMemtable.FlushIterator> scans = new ArrayList<>(openScans);
        for (RustMemtable.FlushIterator scan : scans)
            closeScan(scan);
        rust.close();
        super.discard();
    }
}
