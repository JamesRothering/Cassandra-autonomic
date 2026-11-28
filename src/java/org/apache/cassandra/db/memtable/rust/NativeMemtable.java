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

/**
 * The native methods of the Rust memtable spike ({@code native/memtable-rs/jni}). Nothing in Cassandra uses this
 * class unless a caller loads it. The library is loaded from the absolute path in the system property
 * {@value #LIBRARY_PROPERTY} when the class is initialised, if the property is set, or by {@link #ensureLoaded}
 * (which {@link RustBackedMemtable}'s factory calls with its {@code library} parameter); calling a native method
 * before either throws {@link UnsatisfiedLinkError}.
 * <p>
 * Every {@code long} handle is an opaque id, not a pointer: a stale or unknown handle throws
 * {@link IllegalStateException}. Malformed input throws {@link IllegalArgumentException}; a Rust panic throws
 * {@link RuntimeException}. Methods that fill a {@code byte[]} return the bytes written, 0 for nothing, or
 * {@code -n} when the result needs {@code n} bytes and the array is shorter (nothing is consumed; call again with a
 * larger array). The record formats are documented in {@code native/memtable-rs/core/src/codec.rs}.
 */
final class NativeMemtable
{
    static final String LIBRARY_PROPERTY = "cassandra.rust_memtable.library";

    private static String loaded;

    static
    {
        // A spike-only property, deliberately not in CassandraRelevantProperties so that no core file changes.
        String path = System.getProperty(LIBRARY_PROPERTY); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
        if (path != null)
            ensureLoaded(path);
    }

    private NativeMemtable()
    {
    }

    /**
     * Loads the library from {@code path} (absolute), or from the system property if {@code path} is null, unless
     * one is loaded already. Loading a second, different path is refused: the JVM would keep the first.
     *
     * @throws IllegalStateException if neither a path nor the property is given, or a different library is loaded
     * @throws UnsatisfiedLinkError if the library cannot be loaded
     */
    static synchronized void ensureLoaded(String path)
    {
        if (path == null)
            path = System.getProperty(LIBRARY_PROPERTY); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
        if (loaded != null)
        {
            if (path != null && !path.equals(loaded))
                throw new IllegalStateException("The Rust memtable library is already loaded from " + loaded + "; cannot also load " + path);
            return;
        }
        if (path == null)
            throw new IllegalStateException("Give the Rust memtable library's absolute path in the memtable configuration's 'library' parameter or in -D" + LIBRARY_PROPERTY);
        System.load(path);
        loaded = path;
    }

    /** The path the library was loaded from, or null. */
    static synchronized String loadedPath()
    {
        return loaded;
    }

    /**
     * @param request {@code kind:u32 count:u32 (len:u32 bytes)*}: the implementation ({@link RustMemtable.Kind}),
     *                then strictly increasing byte-comparable shard boundaries
     */
    static native long create(byte[] request, int len);

    /** Drops Java's reference; memory is freed once every flush iterator over the memtable is closed too. */
    static native void release(long handle);

    /** @return the change in owned bytes */
    static native long put(long handle, byte[] update, int len);

    /** @param request {@code key_len:u32 key start_len:u32 start end_len:i32 end}, {@code end_len = -1} for no end */
    static native int read(long handle, byte[] request, int len, byte[] out);

    static native long ownedBytes(long handle);

    static native long partitionCount(long handle);

    /** Stops writes; when it returns no write is in progress. */
    static native void freeze(long handle);

    /** Requires {@link #freeze}. The iterator keeps the memtable's memory alive until closed. */
    static native long openFlush(long handle);

    static native int flushNext(long iterator, byte[] out);

    static native void closeFlush(long iterator);

    /**
     * A scan over the partitions in a key range, read with {@link #flushNext} and closed with {@link #closeFlush}.
     *
     * @param request {@code flags:u8 lower_len:i32 lower upper_len:i32 upper} with byte-comparable bounds, a length of
     *                -1 meaning unbounded; flags: 1 lower bound inclusive, 2 upper bound inclusive, 4 flush (the
     *                memtable must be frozen)
     */
    static native long openScan(long handle, byte[] request, int len);

    /** Consumes the rest of a scan and writes {@code partitions:i64 key_bytes:i64} into {@code out} (16 bytes). */
    static native int scanCount(long iterator, byte[] out);

    /** Live memtables in the high 32 bits, live iterators in the low 32 bits; for leak checks. */
    static native long liveObjects();

    /** Returns {@code x} without touching the JNI environment; measures the bare JNI transition. */
    static native long nopRaw(long x);

    /** Returns {@code x} through the same environment upgrade and error policy as every other method. */
    static native long nop(long x);

    /** Panics in Rust; for tests of the panic-to-exception path. */
    static native void panicForTest();
}
