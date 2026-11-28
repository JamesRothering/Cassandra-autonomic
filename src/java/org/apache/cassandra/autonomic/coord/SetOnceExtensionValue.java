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
import java.util.Objects;

import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.extensions.ExtensionValue;
import org.apache.cassandra.tcm.serialization.Version;

/**
 * An extension value of {@code ClusterMetadata.extensions} that holds an immutable value, set once, and its
 * last-modified epoch: the cluster ledger ({@link ClusterLedgerValue}) and the layout registry
 * ({@code LayoutRegistryValue}). A subclass gives the value's codec.
 *
 * <p>The value of an initialised instance cannot be replaced. The only mutable part is the last-modified epoch, which
 * {@code ClusterMetadata.Transformer.build()} sets in place; a transformation must therefore always put a
 * <em>new</em> instance into the transformer and never the one it read from the previous metadata.
 *
 * <p>{@code withLastModified} mutates and returns {@code this}: its declared return type is the wrapped type
 * {@code V}, but {@code ClusterMetadata.capLastModified} casts the result to {@code ExtensionValue}, and
 * {@code Transformer.build()} ignores the result and relies on the receiver being mutated. That only type-checks
 * where {@code V} is still a type variable (the upstream {@code AbstractExtensionValue} does the same, but cannot be
 * extended from outside its package).
 *
 * <p>Subclasses must never be renamed or moved: {@code ExtensionKey} serializes the name of the value class into every
 * metadata snapshot and constructs it reflectively through its public no-argument constructor. This class may be.
 */
public abstract class SetOnceExtensionValue<V> implements ExtensionValue<V>
{
    private volatile Epoch lastModified = Epoch.EMPTY;
    private volatile V value;

    /** For deserialization. */
    protected SetOnceExtensionValue()
    {
    }

    protected SetOnceExtensionValue(V value)
    {
        this.value = Objects.requireNonNull(value);
    }

    protected abstract void serializeValue(V value, DataOutputPlus out, Version version) throws IOException;

    protected abstract V deserializeValue(DataInputPlus in, Version version) throws IOException;

    protected abstract long serializedValueSize(V value, Version version);

    @Override
    @SuppressWarnings("unchecked")
    public final V withLastModified(Epoch epoch)
    {
        this.lastModified = epoch;
        return (V) this;
    }

    @Override
    public final Epoch lastModified()
    {
        return lastModified;
    }

    @Override
    public final void setValue(V v)
    {
        if (value != null)
            throw new IllegalStateException("The value of a " + getClass().getSimpleName() + " is immutable; create a new value");
        value = Objects.requireNonNull(v);
    }

    @Override
    public final V getValue()
    {
        return value;
    }

    @Override
    public final void serialize(DataOutputPlus out, Version version) throws IOException
    {
        serializeValue(value, out, version);
        Epoch.serializer.serialize(lastModified, out, version);
    }

    @Override
    public final void deserialize(DataInputPlus in, Version version) throws IOException
    {
        setValue(deserializeValue(in, version));
        withLastModified(Epoch.serializer.deserialize(in, version));
    }

    @Override
    public final long serializedSize(Version version)
    {
        return serializedValueSize(value, version) + Epoch.serializer.serializedSize(lastModified, version);
    }

    @Override
    public final boolean equals(Object o)
    {
        if (this == o)
            return true;
        if (o == null || o.getClass() != getClass())
            return false;
        SetOnceExtensionValue<?> that = (SetOnceExtensionValue<?>) o;
        return Objects.equals(lastModified, that.lastModified) && Objects.equals(value, that.value);
    }

    @Override
    public final int hashCode()
    {
        return Objects.hash(lastModified, value);
    }

    @Override
    public final String toString()
    {
        return getClass().getSimpleName() + '{' + value + " lastModified=" + lastModified + '}';
    }
}
