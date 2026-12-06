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

import java.lang.reflect.Field;
import java.nio.ByteBuffer;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.memory.NativePool;

import static org.junit.Assert.assertTrue;

/**
 * {@link RustBackedMemtableTest} with {@code memtable_allocation_type: offheap_objects}, where the memtable pool has an
 * enforced off-heap sub-pool and {@link RustBackedMemtable} records its native bytes there (with the test default,
 * {@code heap_buffers}, it records them on heap). Must run in its own JVM, as {@code MemtableSizeOffheapObjectsTest}.
 */
public class RustBackedMemtableOffheapTest extends RustBackedMemtableTest
{
    // Hides RustBackedMemtableTest.setUpClass, so that the allocation type is set before the memory pool is created.
    @BeforeClass
    public static void setUpClass()
    {
        JavaMemtableHarness.setLibraryPathIfUnset();
        ServerTestUtils.daemonInitialization();
        try
        {
            Field confField = DatabaseDescriptor.class.getDeclaredField("conf");
            confField.setAccessible(true);
            ((Config) confField.get(null)).memtable_allocation_type = Config.MemtableAllocationType.offheap_objects;
        }
        catch (NoSuchFieldException | IllegalAccessException e)
        {
            throw new AssertionError(e);
        }
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        CQLTester.prepareServer();
        requireNetwork();
    }

    @Test
    public void nativeBytesAreRecordedOffHeap() throws Throwable
    {
        assertTrue(AbstractAllocatorMemtable.MEMORY_POOL.toString(), AbstractAllocatorMemtable.MEMORY_POOL instanceof NativePool);
        assertTrue(AbstractAllocatorMemtable.MEMORY_POOL.offHeap.limit > 0);
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH memtable = 'test_rust'");
        ByteBuffer value = ByteBuffer.wrap(new byte[1000]);
        for (int i = 0; i < 1000; i++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", i % 10, i, value);
        Memtable.MemoryUsage usage = Memtable.getMemoryUsage(getCurrentColumnFamilyStore().getCurrentMemtable());
        assertTrue(usage.toString(), usage.ownsOffHeap >= 1_000_000 && usage.ownsOnHeap == 0);
    }
}
