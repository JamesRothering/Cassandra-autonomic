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
import java.util.Objects;
import java.util.UUID;

import org.apache.cassandra.autonomic.coord.ClusterLedger;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.serialization.AsymmetricMetadataSerializer;
import org.apache.cassandra.tcm.serialization.Version;

/**
 * Starts the reverse migration of a split key (design 11.4, ADR-036): the key moves to
 * {@link Phase#REVERSE_ANNOUNCED} in a new generation, owned by the action that holds the
 * {@link org.apache.cassandra.autonomic.coord.Lane#SCHEMA_LAYOUT} lane, with the mode fixed for the whole reverse. The
 * claim advances in the same commit.
 *
 * <p>Accepted from {@link Phase#STEADY} owned by nobody, and from {@link Phase#NEW_ONLY} and {@link Phase#CLEANUP}
 * owned by {@link #previousActionId}, a forward action that holds no claim any more (as for {@code AdoptKey}). The
 * first commit of format 2 values: the registry is upgraded here, if every node of the directory can read format 2.
 *
 * <p>{@link #baseTombstoneMicros} is non-zero only for a key stuck in {@code CLEANUP} at {@code RECONCILE_PAST_DEADLINE}
 * (owner answer 6): the unsplit action wrote the base partition tombstone itself at that time, and the key begins a
 * slow reverse with base state {@code TOMBSTONED(Tt)}.
 */
public final class BeginUnsplit extends KeyTransformation
{
    public static final String NAME = "org.apache.cassandra.autonomic.layout.BeginUnsplit";
    public static final Serializer serializer = new Serializer();

    public final KeyState.ReverseMode mode;
    /** The forward action that owns a {@code NEW_ONLY} or {@code CLEANUP} key; null for a {@code STEADY} key. */
    public final UUID previousActionId;
    /** {@code Tt} of a base tombstone the action wrote for a stuck {@code CLEANUP} key; 0 otherwise. */
    public final long baseTombstoneMicros;

    public BeginUnsplit(UUID actionId, NodeId owner, int expectedStep, TableId logical, ByteBuffer keyBytes, KeyState.ReverseMode mode,
                        UUID previousActionId, long nowMillis, long leaseMillis)
    {
        this(actionId, owner, expectedStep, logical, keyBytes, mode, previousActionId, 0, nowMillis, leaseMillis);
    }

    public BeginUnsplit(UUID actionId, NodeId owner, int expectedStep, TableId logical, ByteBuffer keyBytes, KeyState.ReverseMode mode,
                        UUID previousActionId, long baseTombstoneMicros, long nowMillis, long leaseMillis)
    {
        this(new ClaimStep(actionId, owner, expectedStep, nowMillis, leaseMillis), logical, keyBytes, mode, previousActionId, baseTombstoneMicros);
    }

    private BeginUnsplit(ClaimStep claim, TableId logical, ByteBuffer keyBytes, KeyState.ReverseMode mode, UUID previousActionId, long baseTombstoneMicros)
    {
        super(claim, logical, keyBytes);
        if (baseTombstoneMicros < 0)
            throw new IllegalArgumentException("base tombstone time " + baseTombstoneMicros + " is negative");
        this.mode = Objects.requireNonNull(mode);
        this.previousActionId = previousActionId;
        this.baseTombstoneMicros = baseTombstoneMicros;
    }

    @Override
    public String name()
    {
        return NAME;
    }

    @Override
    String claimPhase()
    {
        return Phase.REVERSE_ANNOUNCED.name();
    }

    @Override
    LayoutRegistry.Result apply(LayoutRegistry registry, ClusterMetadata prev)
    {
        if (previousActionId != null && !previousActionId.equals(claim.actionId) && ClusterLedger.of(prev).claim(previousActionId) != null)
            return LayoutRegistry.rejected("action " + previousActionId + " still holds a claim");
        return registry.withBegunReverse(logical, keyBytes, claim.actionId, previousActionId, mode, baseTombstoneMicros, LayoutRegistry.formatGateRefusal(prev),
                                         prev.nextEpoch(), claim.nowMillis);
    }

    @Override
    Object[] details()
    {
        return new Object[]{ mode, previousActionId, baseTombstoneMicros };
    }

    @Override
    String describe()
    {
        return " " + mode
               + (previousActionId == null ? "" : " from " + previousActionId)
               + (baseTombstoneMicros == 0 ? "" : " base tombstone " + baseTombstoneMicros);
    }

    private static final int FLAG_PREVIOUS = 1;
    private static final int FLAG_TOMBSTONE = 2;

    public static final class Serializer implements AsymmetricMetadataSerializer<Transformation, BeginUnsplit>
    {
        private Serializer()
        {
        }

        @Override
        public void serialize(Transformation t, DataOutputPlus out, Version version) throws IOException
        {
            BeginUnsplit b = (BeginUnsplit) t;
            b.writeHead(FORMAT, out);
            out.writeByte(b.mode.id);
            // bit 0: a previous action follows (the boolean of the first form); bit 1: a base tombstone time follows
            out.writeByte((b.previousActionId != null ? FLAG_PREVIOUS : 0) | (b.baseTombstoneMicros != 0 ? FLAG_TOMBSTONE : 0));
            if (b.previousActionId != null)
                writeUuid(b.previousActionId, out);
            if (b.baseTombstoneMicros != 0)
                out.writeLong(b.baseTombstoneMicros);
        }

        @Override
        public BeginUnsplit deserialize(DataInputPlus in, Version version) throws IOException
        {
            checkFormat(in.readByte(), NAME);
            Head h = Head.read(in);
            int id = in.readByte();
            KeyState.ReverseMode mode = KeyState.ReverseMode.fromId(id);
            if (mode == null)
                throw new IOException("Unknown reverse mode " + id + " in autonomic transformation " + NAME);
            int flags = in.readByte();
            if ((flags & ~(FLAG_PREVIOUS | FLAG_TOMBSTONE)) != 0)
                throw new IOException("Unknown flags " + flags + " in autonomic transformation " + NAME);
            UUID previous = (flags & FLAG_PREVIOUS) != 0 ? readUuid(in) : null;
            long tombstone = (flags & FLAG_TOMBSTONE) != 0 ? in.readLong() : 0;
            return new BeginUnsplit(h.claim, h.logical, h.keyBytes, mode, previous, tombstone);
        }

        @Override
        public long serializedSize(Transformation t, Version version)
        {
            BeginUnsplit b = (BeginUnsplit) t;
            return b.headSize() + 1 + 1 + (b.previousActionId == null ? 0 : 2 * Long.BYTES)
                   + (b.baseTombstoneMicros == 0 ? 0 : Long.BYTES);
        }
    }
}
