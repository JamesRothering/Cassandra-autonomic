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
package org.apache.cassandra.autonomic.layout;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;

import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * A layout transformation of one key of a logical table, committed by the action that owns the key: it carries the
 * claim step, the logical table and the key ({@link AdoptKey}, {@link AdvanceLayout}, {@link BeginUnsplit},
 * {@link FinishKey}, {@link ReleaseKey}, {@link RemoveKey}). A subclass names its own fields in {@link #details()},
 * for equality, and in {@link #describe()}, for {@link #toString()}. Its serializer writes {@link #writeHead} first
 * and reads it back with {@link Head#read}: the format byte, the claim step, the table id and the key, in the order
 * every one of these serializers already used, so the committed log format is unchanged.
 */
abstract class KeyTransformation extends LayoutTransformation
{
    final ClaimStep claim;
    public final TableId logical;
    public final ByteBuffer keyBytes;

    KeyTransformation(ClaimStep claim, TableId logical, ByteBuffer keyBytes)
    {
        this.claim = claim;
        this.logical = Objects.requireNonNull(logical);
        this.keyBytes = TableLayout.key(keyBytes);
    }

    public final UUID actionId()
    {
        return claim.actionId;
    }

    @Override
    final ClaimStep claimStep()
    {
        return claim;
    }

    /** The subclass's own fields, compared by {@link #equals} and hashed by {@link #hashCode}; empty if none. */
    abstract Object[] details();

    /** The subclass's own fields as they follow the key in {@link #toString()}; empty if none. */
    String describe()
    {
        return "";
    }

    @Override
    public final boolean equals(Object o)
    {
        if (o == null || o.getClass() != getClass())
            return false;
        KeyTransformation k = (KeyTransformation) o;
        return claim.equals(k.claim) && logical.equals(k.logical) && keyBytes.equals(k.keyBytes) && Arrays.equals(details(), k.details());
    }

    @Override
    public final int hashCode()
    {
        return 31 * Objects.hash(claim, logical, keyBytes) + Arrays.hashCode(details());
    }

    @Override
    public final String toString()
    {
        return getClass().getSimpleName() + '{' + claim + ' ' + logical + " key=" + ByteBufferUtil.bytesToHex(keyBytes) + describe() + '}';
    }

    /** The format byte, then the claim step, the logical table and the key. */
    final void writeHead(int format, DataOutputPlus out) throws IOException
    {
        out.writeByte(format);
        claim.serialize(out);
        logical.serialize(out);
        writeKey(keyBytes, out);
    }

    /** The size of what {@link #writeHead} writes. */
    final long headSize()
    {
        return 1 + ClaimStep.SERIALIZED_SIZE + logical.serializedSize() + keySize(keyBytes);
    }

    /** What {@link #writeHead} wrote after the format byte, which the caller has read and checked. */
    static final class Head
    {
        final ClaimStep claim;
        final TableId logical;
        final ByteBuffer keyBytes;

        private Head(ClaimStep claim, TableId logical, ByteBuffer keyBytes)
        {
            this.claim = claim;
            this.logical = logical;
            this.keyBytes = keyBytes;
        }

        static Head read(DataInputPlus in) throws IOException
        {
            ClaimStep claim = ClaimStep.deserialize(in);
            TableId logical = TableId.deserialize(in);
            return new Head(claim, logical, readKey(in));
        }
    }
}
