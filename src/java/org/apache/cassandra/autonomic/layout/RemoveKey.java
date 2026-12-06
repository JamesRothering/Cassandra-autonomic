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
import java.util.Collections;
import java.util.Set;
import java.util.UUID;

import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.serialization.AsymmetricMetadataSerializer;
import org.apache.cassandra.tcm.serialization.Version;

/**
 * Removes a key in {@link Phase#ABORTING}, and its layout with the last key (design 2.4), and advances the claim in the
 * same commit. A key in {@link Phase#REVERSE_CLEANUP} is removed too (design 11.4), but only once every natural replica
 * of every bucket partition of its incarnation has reported the reconcile generation.
 */
public final class RemoveKey extends KeyTransformation
{
    public static final String NAME = "org.apache.cassandra.autonomic.layout.RemoveKey";
    public static final Serializer serializer = new Serializer();


    public RemoveKey(UUID actionId, NodeId owner, int expectedStep, TableId logical, ByteBuffer keyBytes, long nowMillis, long leaseMillis)
    {
        this(new ClaimStep(actionId, owner, expectedStep, nowMillis, leaseMillis), logical, keyBytes);
    }

    private RemoveKey(ClaimStep claim, TableId logical, ByteBuffer keyBytes)
    {
        super(claim, logical, keyBytes);
    }

    @Override
    public String name()
    {
        return NAME;
    }

    @Override
    String claimPhase()
    {
        return "KEY_REMOVED";
    }

    @Override
    LayoutRegistry.Result apply(LayoutRegistry registry, ClusterMetadata prev)
    {
        TableLayout layout = registry.layout(logical);
        KeyState state = layout == null ? null : layout.keyState(keyBytes);
        Set<NodeId> replicas = null;
        if (state != null && state.phase == Phase.REVERSE_CLEANUP)
        {
            TableMetadata table = prev.schema.getTableMetadata(logical);
            TableMetadata physical = prev.schema.getTableMetadata(layout.physical);
            replicas = table == null || physical == null ? Collections.emptySet()
                                                         : NaturalReplicas.ofBuckets(prev, table, physical, keyBytes, state.incarnation, layout.buckets);
        }
        return registry.withoutKey(logical, keyBytes, claim.actionId, replicas);
    }

    @Override
    Object[] details()
    {
        return new Object[0];
    }

    public static final class Serializer implements AsymmetricMetadataSerializer<Transformation, RemoveKey>
    {
        private Serializer()
        {
        }

        @Override
        public void serialize(Transformation t, DataOutputPlus out, Version version) throws IOException
        {
            RemoveKey r = (RemoveKey) t;
            r.writeHead(FORMAT, out);
        }

        @Override
        public RemoveKey deserialize(DataInputPlus in, Version version) throws IOException
        {
            checkFormat(in.readByte(), NAME);
            Head h = Head.read(in);
            return new RemoveKey(h.claim, h.logical, h.keyBytes);
        }

        @Override
        public long serializedSize(Transformation t, Version version)
        {
            RemoveKey r = (RemoveKey) t;
            return r.headSize();
        }
    }
}
