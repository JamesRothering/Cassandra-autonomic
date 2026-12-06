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
package org.apache.cassandra.autonomic.coord;

import java.io.IOException;

import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.tcm.extensions.ExtensionKey;
import org.apache.cassandra.tcm.serialization.Version;

/**
 * The {@link ClusterLedger} as stored in {@code ClusterMetadata.extensions} under {@link #KEY}.
 *
 * <p><b>This class must never be renamed or moved</b>: {@code ExtensionKey} serializes the name of the value class
 * into every metadata snapshot and constructs it reflectively through the public no-argument constructor.
 *
 * <p>The ledger it holds is immutable and can be set once. The only mutable part is the last-modified epoch, which
 * {@code ClusterMetadata.Transformer.build()} sets in place; a transformation must therefore always put a
 * <em>new</em> instance into the transformer and never the one it read from the previous metadata.
 */
public final class ClusterLedgerValue extends SetOnceExtensionValue<ClusterLedger>
{
    public static final String ID = "org.apache.cassandra.autonomic.ledger";
    public static final ExtensionKey<ClusterLedger, ClusterLedgerValue> KEY = new ExtensionKey<>(ID, ClusterLedgerValue.class);

    /** For deserialization only. */
    public ClusterLedgerValue()
    {
    }

    public ClusterLedgerValue(ClusterLedger ledger)
    {
        super(ledger);
    }

    @Override
    protected void serializeValue(ClusterLedger value, DataOutputPlus out, Version version) throws IOException
    {
        ClusterLedger.serialize(value, out);
    }

    @Override
    protected ClusterLedger deserializeValue(DataInputPlus in, Version version) throws IOException
    {
        return ClusterLedger.deserialize(in);
    }

    @Override
    protected long serializedValueSize(ClusterLedger value, Version version)
    {
        return ClusterLedger.serializedSize(value);
    }
}
