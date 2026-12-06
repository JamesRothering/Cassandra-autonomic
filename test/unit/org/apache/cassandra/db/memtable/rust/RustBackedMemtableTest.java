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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * {@link RustBackedMemtable} through CQL: a table on {@code memtable = 'test_rust'} (test/conf/cassandra.yaml) is
 * written and read next to a twin table on the default memtable, and every result must be identical, before and
 * after flushes (reads then merge the Rust memtable with sstables it wrote), after commit log replay, through paging
 * and range scans. Also: the refusals of unsupported tables and writes, schema changes and memory accounting.
 * Random sequences: {@code -Drust_memtable.cql_ops=N} (default 3000), seed {@code -Drust_memtable.seed=N}.
 */
public class RustBackedMemtableTest extends CQLTester
{
    private static final int OPS = SpikeProperties.getInt("rust_memtable.cql_ops", 3000);
    private static final long SEED = SpikeProperties.getLong("rust_memtable.seed", System.nanoTime());
    private static final String SCHEMA = "(pk int, ck1 int, ck2 text, v1 int, v2 text, v3 blob, PRIMARY KEY (pk, ck1, ck2))" +
                                         " WITH CLUSTERING ORDER BY (ck1 DESC, ck2 ASC)";

    private String rustTable;
    private String javaTable;

    @BeforeClass
    public static void setUpClass()
    {
        JavaMemtableHarness.setLibraryPathIfUnset();
        ServerTestUtils.daemonInitialization();
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        CQLTester.prepareServer();
        requireNetwork();
    }

    private void createTwins(String schema)
    {
        rustTable = KEYSPACE + '.' + createTable(KEYSPACE, "CREATE TABLE %s " + schema + " AND memtable = 'test_rust'");
        javaTable = KEYSPACE + '.' + createTable(KEYSPACE, "CREATE TABLE %s " + schema);
        assertTrue(cfs(rustTable).getCurrentMemtable() instanceof RustBackedMemtable);
        assertFalse(cfs(javaTable).getCurrentMemtable() instanceof RustBackedMemtable);
    }

    private static ColumnFamilyStore cfs(String qualified)
    {
        String[] parts = qualified.split("\\.");
        return Keyspace.open(parts[0]).getColumnFamilyStore(parts[1]);
    }

    /** Runs {@code cql} (with {@code %s} for the table) on both tables. */
    private void both(String cql, Object... values) throws Throwable
    {
        execute(String.format(cql, rustTable), values);
        execute(String.format(cql, javaTable), values);
    }

    /** The messages of {@code t} and its causes. */
    private static String causes(Throwable t)
    {
        StringBuilder messages = new StringBuilder();
        for (; t != null; t = t.getCause())
            messages.append(t.getMessage()).append('\n');
        return messages.toString();
    }

    private static String hex(ByteBuffer b)
    {
        return b == null ? "null" : ByteBufferUtil.bytesToHex(b);
    }

    private static List<List<String>> rows(UntypedResultSet result)
    {
        List<List<String>> rows = new ArrayList<>();
        List<ColumnSpecification> columns = result.metadata();
        for (UntypedResultSet.Row row : result)
        {
            List<String> values = new ArrayList<>();
            for (ColumnSpecification c : columns)
                values.add(hex(row.getBlob(c.name.toString())));
            rows.add(values);
        }
        return rows;
    }

    private static List<List<String>> rows(com.datastax.driver.core.ResultSet result)
    {
        List<List<String>> rows = new ArrayList<>();
        int columns = result.getColumnDefinitions().size();
        for (com.datastax.driver.core.Row row : result)
        {
            List<String> values = new ArrayList<>();
            for (int i = 0; i < columns; i++)
                values.add(hex(row.getBytesUnsafe(i)));
            rows.add(values);
        }
        return rows;
    }

    /** {@code select} (with {@code %s} for the table) returns the same rows from both tables; returns how many. */
    private int assertSame(String select, Object... values) throws Throwable
    {
        List<List<String>> expected = rows(execute(String.format(select, javaTable), values));
        List<List<String>> actual = rows(execute(String.format(select, rustTable), values));
        assertEquals("seed " + SEED + ": " + select, expected, actual);
        return expected.size();
    }

    private void assertSamePaged(String select, int pageSize) throws Throwable
    {
        List<List<String>> expected = rows(executeNetWithPaging(String.format(select, javaTable), pageSize));
        List<List<String>> actual = rows(executeNetWithPaging(String.format(select, rustTable), pageSize));
        assertEquals("seed " + SEED + ", page size " + pageSize + ": " + select, expected, actual);
    }

    private static final String ALL = "SELECT pk, ck1, ck2, v1, v2, v3, writetime(v1), writetime(v2), writetime(v3) FROM %s";

    private void assertAllSame() throws Throwable
    {
        assertSame(ALL);
        for (int pk = 0; pk < 4; pk++)
        {
            assertSame(ALL + " WHERE pk = ?", pk);
            assertSame(ALL + " WHERE pk = ? ORDER BY ck1 ASC, ck2 DESC", pk);
            assertSame(ALL + " WHERE pk = ? AND ck1 >= 1 AND ck1 < 3", pk);
            assertSame(ALL + " WHERE pk = ? AND ck1 = 1 AND ck2 > 'a'", pk);
            assertSame(ALL + " WHERE pk = ? AND ck1 IN (0, 2)", pk);
            assertSame(ALL + " WHERE pk = ? LIMIT 2", pk);
        }
        assertSame(ALL + " WHERE token(pk) > ? AND token(pk) <= ?", Long.MIN_VALUE / 2, Long.MAX_VALUE / 3);
        assertSame(ALL + " LIMIT 5");
        assertSame("SELECT DISTINCT pk FROM %s");
        assertSame("SELECT count(*) FROM %s");
    }

    @Test
    public void crudFlushAndReadBack() throws Throwable
    {
        createTwins(SCHEMA);
        both("INSERT INTO %s (pk, ck1, ck2, v1, v2, v3) VALUES (1, 1, 'a', 10, 'x', 0x01) USING TIMESTAMP 100");
        both("INSERT INTO %s (pk, ck1, ck2, v1) VALUES (1, 2, 'b', 20) USING TIMESTAMP 100");
        both("UPDATE %s USING TIMESTAMP 101 SET v2 = 'y' WHERE pk = 1 AND ck1 = 3 AND ck2 = 'c'");
        // Explicit timestamps everywhere: the two tables are written by separate statements.
        both("INSERT INTO %s (pk, ck1, ck2, v1) VALUES (2, 1, 'a', 30) USING TIMESTAMP 100 AND TTL 100000");
        both("INSERT INTO %s (pk, ck1, ck2, v1) VALUES (3, 1, 'a', 40) USING TIMESTAMP 100");
        assertAllSame();
        assertRows(execute("SELECT v1, v2 FROM " + rustTable + " WHERE pk = 1 AND ck1 = 1 AND ck2 = 'a'"), row(10, "x"));

        // Deletions: a cell, a row, a partition; then an overwrite that loses and one that wins on timestamp.
        both("DELETE v2 FROM %s USING TIMESTAMP 102 WHERE pk = 1 AND ck1 = 1 AND ck2 = 'a'");
        both("DELETE FROM %s USING TIMESTAMP 102 WHERE pk = 1 AND ck1 = 2 AND ck2 = 'b'");
        both("DELETE FROM %s USING TIMESTAMP 102 WHERE pk = 3");
        both("UPDATE %s USING TIMESTAMP 99 SET v1 = 11 WHERE pk = 1 AND ck1 = 1 AND ck2 = 'a'");
        both("UPDATE %s USING TIMESTAMP 103 SET v3 = 0x02 WHERE pk = 1 AND ck1 = 1 AND ck2 = 'a'");
        assertAllSame();
        assertRows(execute("SELECT v1, v2, v3 FROM " + rustTable + " WHERE pk = 1 AND ck1 = 1 AND ck2 = 'a'"),
                   row(10, null, ByteBuffer.wrap(new byte[]{ 2 })));
        assertEmpty(execute("SELECT * FROM " + rustTable + " WHERE pk = 3"));

        // Flush the Rust table: its data is now in an sstable it wrote through Cassandra's flush.
        long rustPartitions = cfs(rustTable).getCurrentMemtable().partitionCount();
        assertEquals(3, rustPartitions);
        cfs(rustTable).forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertEquals(1, cfs(rustTable).getLiveSSTables().size());
        assertTrue(cfs(rustTable).getCurrentMemtable().isClean());
        assertAllSame();

        // New writes in the new memtable shadow and complete the sstable's data.
        both("UPDATE %s USING TIMESTAMP 104 SET v1 = 12 WHERE pk = 1 AND ck1 = 1 AND ck2 = 'a'");
        both("DELETE FROM %s USING TIMESTAMP 104 WHERE pk = 2");
        both("INSERT INTO %s (pk, ck1, ck2, v1) VALUES (2, 5, 'z', 50) USING TIMESTAMP 105");
        assertAllSame();
        cfs(rustTable).forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        cfs(rustTable).forceMajorCompaction();
        assertAllSame();

        // Data that expires while in the memtable disappears from reads, as in the default memtable.
        both("INSERT INTO %s (pk, ck1, ck2, v1, v2) VALUES (7, 1, 'e', 70, 'expiring') USING TIMESTAMP 200 AND TTL 1");
        both("UPDATE %s USING TIMESTAMP 200 AND TTL 1 SET v1 = 71 WHERE pk = 1 AND ck1 = 1 AND ck2 = 'a'");
        Thread.sleep(2100);
        assertAllSame();
        assertEmpty(execute("SELECT * FROM " + rustTable + " WHERE pk = 7"));
        assertRows(execute("SELECT v1 FROM " + rustTable + " WHERE pk = 1 AND ck1 = 1 AND ck2 = 'a'"), row((Object) null));

        // TRUNCATE discards the memtable (and the sstables).
        both("INSERT INTO %s (pk, ck1, ck2, v1) VALUES (8, 1, 'a', 80) USING TIMESTAMP 300");
        both("TRUNCATE %s");
        assertEmpty(execute("SELECT * FROM " + rustTable));
        assertAllSame();
    }

    @Test
    public void randomOperationsMatchTheDefaultMemtable() throws Throwable
    {
        createTwins(SCHEMA);
        Random random = new Random(SEED);
        String[] ck2 = { "", "a", "ab", "b" };
        int checks = 0;
        for (int i = 0; i < OPS; i++)
        {
            int pk = random.nextInt(4);
            int ck1 = random.nextInt(4);
            String c2 = ck2[random.nextInt(ck2.length)];
            // Few timestamps, so writes and deletions collide and the tie rules decide.
            long ts = random.nextInt(8);
            switch (random.nextInt(12))
            {
                case 0:
                case 1:
                case 2:
                    both("INSERT INTO %s (pk, ck1, ck2, v1, v2) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP " + ts,
                         pk, ck1, c2, random.nextInt(3), ck2[random.nextInt(ck2.length)]);
                    break;
                case 3:
                case 4:
                    both("UPDATE %s USING TIMESTAMP " + ts + " SET v1 = ?, v3 = ? WHERE pk = ? AND ck1 = ? AND ck2 = ?",
                         random.nextInt(3), ByteBuffer.wrap(new byte[]{ (byte) random.nextInt(3) }), pk, ck1, c2);
                    break;
                case 5:
                    both("UPDATE %s USING TIMESTAMP " + ts + " AND TTL 100000 SET v2 = ? WHERE pk = ? AND ck1 = ? AND ck2 = ?",
                         ck2[random.nextInt(ck2.length)], pk, ck1, c2);
                    break;
                case 6:
                    both("DELETE v1 FROM %s USING TIMESTAMP " + ts + " WHERE pk = ? AND ck1 = ? AND ck2 = ?", pk, ck1, c2);
                    break;
                case 7:
                    both("DELETE FROM %s USING TIMESTAMP " + ts + " WHERE pk = ? AND ck1 = ? AND ck2 = ?", pk, ck1, c2);
                    break;
                case 8:
                    if (random.nextInt(4) == 0)
                        both("DELETE FROM %s USING TIMESTAMP " + ts + " WHERE pk = ?", pk);
                    break;
                case 9:
                    both("BEGIN UNLOGGED BATCH " +
                         "INSERT INTO %1$s (pk, ck1, ck2, v1) VALUES (?, ?, ?, ?) USING TIMESTAMP " + ts + "; " +
                         "INSERT INTO %1$s (pk, ck1, ck2, v1) VALUES (?, ?, ?, ?) USING TIMESTAMP " + ts + "; " +
                         "APPLY BATCH", pk, ck1, c2, 1, pk, (ck1 + 1) % 4, c2, 2);
                    break;
                case 10:
                    // Flush either table on its own: results must not depend on where the data is.
                    cfs(random.nextBoolean() ? rustTable : javaTable).forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
                    break;
                default:
                    assertSame(ALL + " WHERE pk = ?", pk);
                    checks++;
            }
            if (i % 500 == 499)
            {
                assertAllSame();
                assertSamePaged(ALL, 3);
                assertSamePaged(ALL + " WHERE pk = 1", 2);
                checks++;
            }
        }
        assertAllSame();
        cfs(rustTable).forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        cfs(javaTable).forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertAllSame();
        logger.info("RustBackedMemtableTest seed {}: {} operations, {} point checks and full comparisons, all identical", SEED, OPS, checks);
    }

    @Test
    public void commitLogReplayRestoresTheMemtable() throws Throwable
    {
        CommitLog.instance.resetUnsafe(true);
        createTwins(SCHEMA);
        for (int i = 0; i < 200; i++)
            both("INSERT INTO %s (pk, ck1, ck2, v1, v2) VALUES (?, ?, 'r', ?, 'replayed') USING TIMESTAMP " + i, i % 7, i % 5, i);
        both("DELETE FROM %s USING TIMESTAMP 1000 WHERE pk = 3");
        both("DELETE v2 FROM %s USING TIMESTAMP 1000 WHERE pk = 4 AND ck1 = 1 AND ck2 = 'r'");
        List<List<String>> before = rows(execute(String.format(ALL, rustTable)));
        assertSame(ALL);

        // Drop the memtable's contents without flushing, then replay the commit log into a new Rust memtable.
        cfs(rustTable).clearUnsafe();
        assertEmpty(execute(String.format(ALL, rustTable)));
        CommitLog.instance.resetUnsafe(false);
        assertTrue(cfs(rustTable).getCurrentMemtable() instanceof RustBackedMemtable);
        assertEquals(before, rows(execute(String.format(ALL, rustTable))));
        assertSame(ALL);
    }

    @Test
    public void unsupportedTablesAreRefused() throws Throwable
    {
        String[] schemas = {
            "(pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck))",
            "(pk int PRIMARY KEY, l list<int>)",
            "(pk int PRIMARY KEY, m map<int, int>)",
            "(pk int PRIMARY KEY, c counter)",
        };
        for (String schema : schemas)
        {
            try
            {
                createTable(KEYSPACE, "CREATE TABLE %s " + schema + " WITH memtable = 'test_rust'");
                fail("created a Rust memtable table with " + schema);
            }
            catch (RuntimeException e)
            {
                assertTrue(e.toString(), causes(e).contains("Rust memtable"));
            }
        }
        // Frozen collections are plain cells, and are supported.
        createTable(KEYSPACE, "CREATE TABLE %s (pk int PRIMARY KEY, l frozen<list<int>>) WITH memtable = 'test_rust'");
        execute("INSERT INTO %s (pk, l) VALUES (1, [1, 2])");
        assertRows(execute("SELECT l FROM %s WHERE pk = 1"), row(List.of(1, 2)));

        // Switching an unsupported table to the Rust memtable, or making a Rust table unsupported, is refused.
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck))");
        assertInvalidThrowMessage("Rust memtable", Exception.class, "ALTER TABLE %s WITH memtable = 'test_rust'");
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'test_rust'");
        assertInvalidThrowMessage("Rust memtable", Exception.class, "ALTER TABLE %s ADD s int static");
        assertInvalidThrowMessage("Rust memtable", Exception.class, "ALTER TABLE %s ADD l set<int>");
        assertTrue(getCurrentColumnFamilyStore().getCurrentMemtable() instanceof RustBackedMemtable);
    }

    @Test
    public void unsupportedWritesAreRefusedBeforeTheCommitLog() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'test_rust'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 1)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 2)");
        assertInvalidThrowMessage("range tombstone", Exception.class, "DELETE FROM %s WHERE pk = 1 AND ck > 1");
        assertInvalidThrowMessage("range tombstone", Exception.class, "DELETE FROM %s WHERE pk = 1 AND ck >= 0 AND ck < 5");
        assertRows(execute("SELECT ck, v FROM %s WHERE pk = 1"), row(1, 1), row(2, 2));
        // Had a refused write reached the commit log, replaying it would be refused again and the replay would throw
        // (CommitLogReplayer.blockForWrites waits on every replayed mutation). (Comparing commit log positions does
        // not work: the periodic sync writes 8-byte sync markers.)
        getCurrentColumnFamilyStore().clearUnsafe();
        CommitLog.instance.resetUnsafe(false);
        assertRows(execute("SELECT ck, v FROM %s WHERE pk = 1"), row(1, 1), row(2, 2));

        // Creating a secondary index validates the table again (TableMetadata.validate), so it is refused too.
        try
        {
            createIndex("CREATE INDEX ON %s (v)");
            fail("created an index on a Rust memtable table");
        }
        catch (RuntimeException e)
        {
            assertTrue(e.toString(), causes(e).contains("secondary indexes"));
        }
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, 1)");
        assertRows(execute("SELECT v FROM %s WHERE pk = 2"), row(1));
    }

    @Test
    public void addingAColumnKeepsStoredCellsInTheirColumns() throws Throwable
    {
        // Columns sort by name, so 'a' lands before 'v1' and 'v2' and shifts their positions.
        createTwins("(pk int, ck int, v1 int, v2 int, PRIMARY KEY (pk, ck)) WITH comment = ''");
        both("INSERT INTO %s (pk, ck, v1, v2) VALUES (1, 1, 10, 20)");
        both("ALTER TABLE %s ADD a int");
        both("INSERT INTO %s (pk, ck, a, v2) VALUES (1, 2, 5, 21)");
        assertTrue(cfs(rustTable).getCurrentMemtable() instanceof RustBackedMemtable);
        assertRows(execute("SELECT ck, a, v1, v2 FROM " + rustTable + " WHERE pk = 1"), row(1, null, 10, 20), row(2, 5, null, 21));
        assertSame("SELECT * FROM %s");
        both("ALTER TABLE %s DROP v1");
        assertSame("SELECT * FROM %s");
        cfs(rustTable).forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertSame("SELECT * FROM %s");
    }

    @Test
    public void memoryIsAccountedAndReleasedByFlush() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH memtable = 'test_rust'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable memtable = cfs.getCurrentMemtable();
        ByteBuffer value = ByteBuffer.wrap(new byte[1000]);
        for (int i = 0; i < 2000; i++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", i % 100, i, value);
        Memtable.MemoryUsage usage = Memtable.getMemoryUsage(memtable);
        long owned = usage.ownsOnHeap + usage.ownsOffHeap;
        // 2000 values of 1000 bytes: at least that much, and not wildly more.
        assertTrue(usage.toString(), owned >= 2_000_000 && owned < 4_000_000);
        assertEquals(100, memtable.partitionCount());
        assertTrue(memtable.getLiveDataSize() >= 2_000_000);
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        // The flushed memtable's allocator is released when it is discarded, which happens asynchronously after the
        // flush's read barrier.
        Util.spinAssertEquals(0L, () -> {
            Memtable.MemoryUsage after = Memtable.getMemoryUsage(memtable);
            return after.ownsOnHeap + after.ownsOffHeap;
        }, 10);
        assertRows(execute("SELECT count(*) FROM %s"), row(2000L));
    }
}
