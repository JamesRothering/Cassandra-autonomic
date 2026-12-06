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
package org.apache.cassandra.autonomic.monitor.sensors;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.LatencySubscribers;
import org.apache.cassandra.net.MessagingService;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * Hot-path half of the layer's peer reply record (FM-CLU-02, decision 11): subscribes to the latency feed the
 * dynamic snitch uses ({@link LatencySubscribers}) and keeps, per peer, a cumulative histogram of read reply times
 * in microseconds, the count of range replies and of read timeouts, and the time of the newest reply. Local reads
 * ({@link LatencySubscribers.Source#LOCAL}, measured from the start of the client request) and Accord replies are
 * ignored. A sample costs one map lookup and two atomic writes, with no lock and no allocation once the peer is
 * known. Reply times are measured with {@code approxTime}, so they have about 2 ms resolution
 * ({@code cassandra.approximate_time_precision_ms}). {@link PeerLatencySensor} reads it.
 */
public final class PeerReplyRecorder implements LatencySubscribers.Subscriber
{
    /** Bucket 0 is below 256 us; then 4 buckets per octave up to 2^24 us (16.8 s); the last holds the rest. */
    public static final int BUCKETS = 66;
    private static final int FIRST_OCTAVE = 8;

    private static final PeerReplyRecorder INSTANCE = new PeerReplyRecorder();

    /** Cumulative counters of one peer; written on request paths, read by the sensor. */
    public static final class Counters
    {
        final AtomicLongArray replies = new AtomicLongArray(BUCKETS);
        final AtomicLong ranges = new AtomicLong();
        final AtomicLong timeouts = new AtomicLong();
        /** {@code approxTime} of the newest read reply, 0 if none. */
        final AtomicLong newestNanos = new AtomicLong();

        public long replies(int bucket)
        {
            return replies.get(bucket);
        }

        public long ranges()
        {
            return ranges.get();
        }

        public long timeouts()
        {
            return timeouts.get();
        }

        public long newestNanos()
        {
            return newestNanos.get();
        }
    }

    private final Map<InetAddressAndPort, Counters> peers = new ConcurrentHashMap<>();
    private volatile boolean enabled;
    private boolean subscribed;

    @VisibleForTesting
    PeerReplyRecorder()
    {
    }

    public static PeerReplyRecorder instance()
    {
        return INSTANCE;
    }

    /** Subscribes once (the feed has no unsubscribe) and starts recording. */
    public synchronized void start()
    {
        if (!subscribed)
        {
            MessagingService.instance().latencySubscribers.subscribe(this);
            subscribed = true;
        }
        enabled = true;
    }

    /** Stops recording and drops what was recorded. */
    public synchronized void stop()
    {
        enabled = false;
        peers.clear();
    }

    @VisibleForTesting
    void enableForTest()
    {
        enabled = true;
    }

    @Override
    public void receiveTiming(InetAddressAndPort address, long latency, TimeUnit unit)
    {
        // only sourced samples are recorded
    }

    @Override
    public void receive(InetAddressAndPort address, long latency, TimeUnit unit, LatencySubscribers.Source source)
    {
        if (!enabled || address == null)
            return;
        switch (source)
        {
            case READ_REPLY:
                Counters c = counters(address);
                c.replies.incrementAndGet(bucket(unit.toMicros(latency)));
                c.newestNanos.lazySet(approxTime.now());
                break;
            case RANGE_REPLY:
                counters(address).ranges.incrementAndGet();
                break;
            case TIMEOUT:
                counters(address).timeouts.incrementAndGet();
                break;
            default:
                // LOCAL and ACCORD are not peer read replies
        }
    }

    private Counters counters(InetAddressAndPort address)
    {
        Counters c = peers.get(address);
        return c != null ? c : peers.computeIfAbsent(address, a -> new Counters());
    }

    /** The peers with counters; the map is live. */
    public Map<InetAddressAndPort, Counters> peers()
    {
        return peers;
    }

    public void forget(InetAddressAndPort address)
    {
        peers.remove(address);
    }

    /** Histogram bucket of a reply time in microseconds. */
    public static int bucket(long micros)
    {
        if (micros < (1L << FIRST_OCTAVE))
            return 0;
        int octave = 63 - Long.numberOfLeadingZeros(micros);
        if (octave >= FIRST_OCTAVE + 16)
            return BUCKETS - 1;
        int sub = (int) (micros >>> (octave - 2)) & 3;
        return 1 + (octave - FIRST_OCTAVE) * 4 + sub;
    }

    /** Inclusive lower bound of a bucket in microseconds. */
    public static long lowerBound(int bucket)
    {
        if (bucket == 0)
            return 0;
        if (bucket == BUCKETS - 1)
            return 1L << (FIRST_OCTAVE + 16);
        int octave = FIRST_OCTAVE + (bucket - 1) / 4;
        int sub = (bucket - 1) % 4;
        return (long) (4 + sub) << (octave - 2);
    }

    /** Representative value of a bucket: the geometric middle (at most about 12% from any value in it). */
    public static double middle(int bucket)
    {
        if (bucket == 0)
            return 128;
        if (bucket == BUCKETS - 1)
            return lowerBound(bucket);
        return Math.sqrt((double) lowerBound(bucket) * lowerBound(bucket + 1));
    }
}
