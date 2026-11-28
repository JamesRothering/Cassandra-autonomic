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

import org.apache.cassandra.autonomic.coord.SetOnceExtensionValue;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.tcm.extensions.ExtensionKey;
import org.apache.cassandra.tcm.serialization.Version;

/**
 * The layout registry as it is held in {@code ClusterMetadata.extensions} (design 2.3). Same constraints as the
 * cluster ledger value (overview 6.2): an {@code ExtensionValue}, public no-argument constructor,
 * class never renamed, the registry of an initialised value cannot be replaced, and a transformation always puts a
 * new value object because {@code build()} sets the last-modified epoch in place.
 */
public final class LayoutRegistryValue extends SetOnceExtensionValue<LayoutRegistry>
{
    public static final String ID = "org.apache.cassandra.autonomic.layouts";
    public static final ExtensionKey<LayoutRegistry, LayoutRegistryValue> KEY = new ExtensionKey<>(ID, LayoutRegistryValue.class);

    /** For deserialization only. */
    public LayoutRegistryValue()
    {
    }

    public LayoutRegistryValue(LayoutRegistry registry)
    {
        super(registry);
    }

    @Override
    protected void serializeValue(LayoutRegistry value, DataOutputPlus out, Version version) throws IOException
    {
        LayoutRegistry.serialize(value, out, version);
    }

    @Override
    protected LayoutRegistry deserializeValue(DataInputPlus in, Version version) throws IOException
    {
        return LayoutRegistry.deserialize(in, version);
    }

    @Override
    protected long serializedValueSize(LayoutRegistry value, Version version)
    {
        return LayoutRegistry.serializedSize(value, version);
    }
}
