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
package org.apache.cassandra.net;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

import org.apache.cassandra.locator.InetAddressAndPort;

/**
 * Fan-out of request latencies to {@link org.apache.cassandra.locator.DynamicEndpointSnitch} and to the autonomic
 * layer's peer reply record. Each sample carries its {@link Source}; the snitch receives every source through
 * {@link Subscriber#receiveTiming}, exactly as before the source existed.
 */
public class LatencySubscribers
{
    /** Where a sample comes from. */
    public enum Source
    {
        /** A successful READ_RSP to a callback that tracks latency (data, digest, read repair, protection reads). */
        READ_REPLY,
        /** A successful RANGE_RSP to a callback that tracks latency (range scans). */
        RANGE_REPLY,
        /** A tracked callback expired; the latency is the callback's timeout, not a reply time. */
        TIMEOUT,
        /** This node's own read of its copy, measured from the start of the client request. */
        LOCAL,
        /** An Accord reply, any verb. */
        ACCORD
    }

    public interface Subscriber
    {
        void receiveTiming(InetAddressAndPort address, long latency, TimeUnit unit);

        /** A sample with its source; the default ignores the source. Called on request paths: must be cheap. */
        default void receive(InetAddressAndPort address, long latency, TimeUnit unit, Source source)
        {
            receiveTiming(address, latency, unit);
        }
    }

    private static final class Both implements Subscriber
    {
        private final Subscriber a;
        private final Subscriber b;

        Both(Subscriber a, Subscriber b)
        {
            this.a = a;
            this.b = b;
        }

        @Override
        public void receiveTiming(InetAddressAndPort address, long latency, TimeUnit unit)
        {
            a.receiveTiming(address, latency, unit);
            b.receiveTiming(address, latency, unit);
        }

        @Override
        public void receive(InetAddressAndPort address, long latency, TimeUnit unit, Source source)
        {
            a.receive(address, latency, unit, source);
            b.receive(address, latency, unit, source);
        }
    }

    private volatile Subscriber subscribers;
    private static final AtomicReferenceFieldUpdater<LatencySubscribers, Subscriber> subscribersUpdater
        = AtomicReferenceFieldUpdater.newUpdater(LatencySubscribers.class, Subscriber.class, "subscribers");

    private static Subscriber merge(Subscriber a, Subscriber b)
    {
        if (a == null) return b;
        if (b == null) return a;
        return new Both(a, b);
    }

    public void subscribe(Subscriber subscriber)
    {
        subscribersUpdater.accumulateAndGet(this, subscriber, LatencySubscribers::merge);
    }

    public void add(InetAddressAndPort address, long latency, TimeUnit unit, Source source)
    {
        Subscriber subscribers = this.subscribers;
        if (subscribers != null)
            subscribers.receive(address, latency, unit, source);
    }

    /**
     * Track latency information for the dynamic snitch
     *
     * @param cb      the callback associated with this message -- this lets us know if it's a message type we're interested in
     * @param address the host that replied to the message
     */
    public void maybeAdd(RequestCallback cb, InetAddressAndPort address, long latency, TimeUnit unit, Source source)
    {
        if (cb.trackLatencyForSnitch())
            add(address, latency, unit, source);
    }
}
