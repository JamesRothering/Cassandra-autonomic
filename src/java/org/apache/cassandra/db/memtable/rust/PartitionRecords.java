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
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Iterator;
import java.util.function.IntFunction;
import java.util.function.ToIntFunction;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/**
 * Writes partitions in the record format the Rust memtable reads and returns ({@code codec.rs}). Keys and
 * clusterings are written in their byte-comparable form ({@code ByteComparable.Version.OSS50}), so Rust orders
 * them by byte comparison; a cell's column is its index in the table's regular columns, which sorts like the
 * columns themselves.
 * <p>
 * Supported: regular simple-column cells, cell tombstones, expiring cells, row liveness, row deletions and partition
 * deletions. Static rows, range tombstones, complex (collection) columns and counters throw
 * {@link UnsupportedOperationException}.
 * <p>
 * How a column becomes a number is the caller's choice ({@code columnIds}). The spike's tests use the column's
 * index in the table's regular columns ({@link #write(DataOutputBuffer, PartitionUpdate)}); {@link RustBackedMemtable}
 * uses its own dictionary, because the index of a column changes when a column is added and a memtable outlives
 * such a schema change. Cells are written in increasing id order, as Rust requires, and read back in column order.
 */
public final class PartitionRecords
{
    static final ByteComparable.Version VERSION = ByteComparable.Version.OSS50;

    private PartitionRecords()
    {
    }

    /**
     * Writes an update as one record, with its rows as stored. This deliberately does not use
     * {@code update.unfilteredIterator()}, which would filter the rows by the update's own partition deletion: the
     * memtable receives the raw rows, as Cassandra's memtable does in {@code put}.
     */
    public static void write(DataOutputBuffer out, PartitionUpdate update) throws IOException
    {
        write(out, update, positional(update.metadata()));
    }

    /** As {@link #write(DataOutputBuffer, PartitionUpdate)}, with the caller's column numbering. */
    public static void write(DataOutputBuffer out, PartitionUpdate update, ToIntFunction<ColumnMetadata> columnIds) throws IOException
    {
        write(out, update.metadata(), update.partitionKey(), update.partitionLevelDeletion(), update.staticRow(), update.iterator(), columnIds);
    }

    /** Writes one partition record as a read sees it. The iterator is consumed, not closed. */
    public static void write(DataOutputBuffer out, TableMetadata metadata, UnfilteredRowIterator partition) throws IOException
    {
        write(out, metadata, partition.partitionKey(), partition.partitionLevelDeletion(), partition.staticRow(), partition, positional(metadata));
    }

    /** A column's index in the table's regular columns. */
    static ToIntFunction<ColumnMetadata> positional(TableMetadata metadata)
    {
        return column -> metadata.regularColumns().simpleIdx(column);
    }

    private static void write(DataOutputBuffer out, TableMetadata metadata, DecoratedKey key, DeletionTime partitionDeletion,
                              Row staticRow, Iterator<? extends Unfiltered> rows, ToIntFunction<ColumnMetadata> columnIds) throws IOException
    {
        if (!staticRow.isEmpty())
            throw new UnsupportedOperationException("static rows are not supported by the Rust memtable spike");
        writeKey(out, key);
        writeDeletion(out, partitionDeletion);
        int countAt = out.getLength();
        out.writeInt(0);
        int count = 0;
        while (rows.hasNext())
        {
            Unfiltered unfiltered = rows.next();
            if (!unfiltered.isRow())
                throw new UnsupportedOperationException("range tombstones are not supported by the Rust memtable spike");
            writeRow(out, metadata, (Row) unfiltered, columnIds);
            count++;
        }
        patchInt(out, countAt, count);
    }

    public static void writeKey(DataOutputBuffer out, DecoratedKey key) throws IOException
    {
        writeComparable(out, key.asComparableBytes(VERSION));
    }

    /** Writes {@code len:u32} then the bytes of {@code source}. */
    static void writeComparable(DataOutputBuffer out, ByteSource source) throws IOException
    {
        int lengthAt = out.getLength();
        out.writeInt(0);
        int b;
        while ((b = source.next()) != ByteSource.END_OF_STREAM)
            out.writeByte(b);
        patchInt(out, lengthAt, out.getLength() - lengthAt - 4);
    }

    private static void writeRow(DataOutputBuffer out, TableMetadata metadata, Row row, ToIntFunction<ColumnMetadata> columnIds) throws IOException
    {
        writeComparable(out, metadata.comparator.asByteComparable(row.clustering()).asComparableBytes(VERSION));
        LivenessInfo liveness = row.primaryKeyLivenessInfo();
        out.writeLong(liveness.timestamp());
        out.writeInt(liveness.ttl());
        out.writeLong(liveness.localExpirationTime());
        writeDeletion(out, row.deletion().time());
        out.writeByte(row.deletion().isShadowable() ? 1 : 0);
        // Ids in column order are usually increasing already; sort (id << 32 | position) pairs when they are not.
        int columns = row.columnCount();
        long[] order = new long[columns];
        Cell<?>[] cells = new Cell<?>[columns];
        int n = 0;
        boolean sorted = true;
        for (ColumnData data : row)
        {
            if (data.column().isComplex())
                throw new UnsupportedOperationException("complex columns are not supported by the Rust memtable spike");
            Cell<?> cell = (Cell<?>) data;
            if (cell.isCounterCell())
                throw new UnsupportedOperationException("counters are not supported by the Rust memtable spike");
            int id = columnIds.applyAsInt(cell.column());
            if (id < 0)
                throw new IllegalStateException("no id for column " + cell.column());
            order[n] = ((long) id << 32) | n;
            sorted &= n == 0 || order[n] > order[n - 1];
            cells[n++] = cell;
        }
        if (!sorted)
            Arrays.sort(order, 0, n);
        out.writeInt(n);
        for (int i = 0; i < n; i++)
        {
            Cell<?> cell = cells[(int) order[i]];
            out.writeInt((int) (order[i] >>> 32));
            out.writeLong(cell.timestamp());
            out.writeInt(cell.ttl());
            out.writeLong(cell.localDeletionTime());
            ByteBuffer value = cell.buffer();
            out.writeInt(value.remaining());
            out.write(value.duplicate());
        }
    }

    /**
     * Reads one partition record at {@code in}'s position (which must be backed by an array) and advances past it.
     * Every byte is copied, so {@code in} may be reused afterwards. The rows are as stored: the memtable has already
     * applied the partition deletion to them, so the result does not report shadowed data.
     *
     * @param comparator the table's clustering comparator when the data was written
     * @param columns the column of each id the record's cells carry
     * @param partitionColumns the columns the result declares; must include every column of a cell in the record
     */
    public static PartitionUpdate read(ByteBuffer in, TableMetadata metadata, ClusteringComparator comparator,
                                       IntFunction<ColumnMetadata> columns, RegularAndStaticColumns partitionColumns)
    {
        byte[] array = in.array();
        int base = in.arrayOffset();
        int keyLength = in.getInt();
        DecoratedKey key = BufferDecoratedKey.fromByteComparable(ByteComparable.fixedLength(array, base + in.position(), keyLength),
                                                                 VERSION, metadata.partitioner);
        in.position(in.position() + keyLength);
        DeletionTime partitionDeletion = readDeletion(in);
        int rowCount = in.getInt();
        PartitionUpdate.Builder builder = new PartitionUpdate.Builder(metadata, key, partitionColumns, rowCount, false);
        builder.addPartitionDeletion(partitionDeletion);
        Cell<?>[] cells = new Cell<?>[8];
        for (int r = 0; r < rowCount; r++)
        {
            int clusteringLength = in.getInt();
            Clustering<ByteBuffer> clustering = comparator.clusteringFromByteComparable(ByteBufferAccessor.instance,
                                                                                         ByteComparable.fixedLength(array, base + in.position(), clusteringLength));
            in.position(in.position() + clusteringLength);
            long timestamp = in.getLong();
            int ttl = in.getInt();
            long expiration = in.getLong();
            LivenessInfo liveness = timestamp == LivenessInfo.NO_TIMESTAMP ? LivenessInfo.EMPTY
                                                                           : LivenessInfo.withExpirationTime(timestamp, ttl, expiration);
            DeletionTime rowDeletion = readDeletion(in);
            boolean shadowable = in.get() != 0;
            int cellCount = in.getInt();
            if (cells.length < cellCount)
                cells = new Cell<?>[cellCount];
            for (int c = 0; c < cellCount; c++)
            {
                ColumnMetadata column = columns.apply(in.getInt());
                long cellTimestamp = in.getLong();
                int cellTtl = in.getInt();
                long localDeletionTime = in.getLong();
                byte[] value = new byte[in.getInt()];
                in.get(value);
                cells[c] = new BufferCell(column, cellTimestamp, cellTtl, localDeletionTime, ByteBuffer.wrap(value), null);
            }
            // Ids follow the dictionary's order, not necessarily the columns'.
            Arrays.sort(cells, 0, cellCount, (a, b) -> a.column().compareTo(b.column()));
            Row.Builder row = BTreeRow.sortedBuilder();
            row.newRow(clustering);
            row.addPrimaryKeyLivenessInfo(liveness);
            row.addRowDeletion(rowDeletion.isLive() ? Row.Deletion.LIVE : new Row.Deletion(rowDeletion, shadowable));
            for (int c = 0; c < cellCount; c++)
                row.addCell(cells[c]);
            builder.add(row.build());
        }
        return builder.build();
    }

    private static DeletionTime readDeletion(ByteBuffer in)
    {
        long markedForDeleteAt = in.getLong();
        long localDeletionTime = in.getLong();
        return markedForDeleteAt == Long.MIN_VALUE && localDeletionTime == Long.MAX_VALUE ? DeletionTime.LIVE
                                                                                          : DeletionTime.build(markedForDeleteAt, localDeletionTime);
    }

    private static void writeDeletion(DataOutputBuffer out, DeletionTime deletion) throws IOException
    {
        out.writeLong(deletion.markedForDeleteAt());
        out.writeLong(deletion.localDeletionTime());
    }

    private static void patchInt(DataOutputBuffer out, int at, int value)
    {
        byte[] data = out.getData();
        data[at] = (byte) (value >>> 24);
        data[at + 1] = (byte) (value >>> 16);
        data[at + 2] = (byte) (value >>> 8);
        data[at + 3] = (byte) value;
    }
}
