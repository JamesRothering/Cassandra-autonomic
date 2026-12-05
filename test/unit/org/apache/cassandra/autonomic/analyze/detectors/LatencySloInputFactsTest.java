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
package org.apache.cassandra.autonomic.analyze.detectors;

import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.metrics.CassandraMetricsRegistry;
import org.apache.cassandra.metrics.ClientRequestsMetricsHolder;
import org.apache.cassandra.metrics.DecayingEstimatedHistogramReservoir;
import org.apache.cassandra.metrics.LatencyMetrics;
import org.apache.cassandra.utils.FreeRunningClock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * What the p99 that the learned SLO is made of physically measures, against the real classes
 * ({@code ClientRequestSensor} and {@code TableSensor} read {@code latency.getSnapshot().get99thPercentile()} of a
 * {@link LatencyMetrics}): the unit, the bucket resolution, and the decay that makes an idle class's p99 a stale
 * value of old counts (why {@link LatencySlo} learns and judges only with traffic, ADR-045).
 */
public class LatencySloInputFactsTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void coordinatorP99IsInMicrosecondsWithBucketsAbout20PercentApart()
    {
        LatencyMetrics read = ClientRequestsMetricsHolder.readMetrics;
        for (int i = 0; i < 1000; i++)
            read.addNano(TimeUnit.MILLISECONDS.toNanos(20));
        double p99 = read.latency.getSnapshot().get99thPercentile();
        // 20 ms recorded reads as 20000-24000 us: microseconds, rounded up to the bucket's upper bound
        assertTrue("p99 " + p99, p99 >= 20_000 && p99 <= 24_000);
        assertEquals(DecayingEstimatedHistogramReservoir.class.getName() + "$EstimatedHistogramReservoirSnapshot",
                     read.latency.getSnapshot().getClass().getName());
    }

    @Test
    public void tableLatencyIsTheSameKindOfHistogram()
    {
        LatencyMetrics table = new LatencyMetrics("ClientRequest", "SloFacts");
        for (int i = 0; i < 1000; i++)
            table.addNano(TimeUnit.MICROSECONDS.toNanos(500));
        double p99 = table.latency.getSnapshot().get99thPercentile();
        assertTrue("p99 " + p99, p99 >= 500 && p99 <= 600);
    }

    /** The reservoir {@code CassandraMetricsRegistry.createReservoir(MICROSECONDS)} wraps, on a test clock. */
    private static DecayingEstimatedHistogramReservoir reservoir(FreeRunningClock clock)
    {
        return new DecayingEstimatedHistogramReservoir(DecayingEstimatedHistogramReservoir.DEFAULT_ZERO_CONSIDERATION,
                                                       DecayingEstimatedHistogramReservoir.LOW_BUCKET_COUNT,
                                                       DecayingEstimatedHistogramReservoir.DEFAULT_STRIPE_COUNT,
                                                       clock, DecayingEstimatedHistogramReservoir.LANDMARK_RESET_INTERVAL_IN_NS);
    }

    /**
     * With no new operation the p99 still moves: the snapshot rounds each bucket's decayed count, so a few slow
     * operations vanish while many fast ones remain (measured: 51012 us to 1109 us after three idle minutes). The p99
     * of an idle class follows the rounding of old counts, not the node's current latency.
     */
    @Test
    public void anIdleClassP99MovesWithoutAnyOperation()
    {
        assertTrue(CassandraMetricsRegistry.createReservoir(TimeUnit.MICROSECONDS) != null);
        assertEquals(60, DecayingEstimatedHistogramReservoir.HALF_TIME_IN_S);
        FreeRunningClock clock = new FreeRunningClock(0);
        DecayingEstimatedHistogramReservoir r = reservoir(clock);
        for (int i = 0; i < 98; i++)
            r.update(1_000);
        r.update(50_000);
        r.update(50_000);
        double busy = r.getSnapshot().get99thPercentile();
        assertTrue("p99 " + busy, busy >= 50_000);
        clock.advance(3, TimeUnit.MINUTES);
        double idle = r.getSnapshot().get99thPercentile();
        assertTrue("p99 " + idle, idle >= 1_000 && idle <= 1_200);
    }

    @Test
    public void newTrafficOutweighsOldSamplesWithinMinutes()
    {
        FreeRunningClock clock = new FreeRunningClock(0);
        DecayingEstimatedHistogramReservoir r = reservoir(clock);
        for (int i = 0; i < 100; i++)
            r.update(50_000);
        // 100 fast operations a second for three minutes: the old slow ones weigh 2^-3 each against 1 for a new one
        for (int s = 0; s < 180; s++)
        {
            clock.advance(1, TimeUnit.SECONDS);
            for (int i = 0; i < 100; i++)
                r.update(1_000);
        }
        double p99 = r.getSnapshot().get99thPercentile();
        assertTrue("p99 " + p99, p99 <= 1_200);
    }
}
