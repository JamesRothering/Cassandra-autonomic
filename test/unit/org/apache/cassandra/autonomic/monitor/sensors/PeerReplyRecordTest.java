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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.autonomic.config.AutonomicConfig;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.LatencySubscribers;
import org.apache.cassandra.net.LatencySubscribers.Source;
import org.apache.cassandra.service.AbstractWriteResponseHandler;
import org.apache.cassandra.service.reads.ReadCallback;
import org.apache.cassandra.utils.MonotonicClock;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The layer's peer reply record (decision 11): the hot-path recorder, the sensor's window and history, the gossiped
 * opinions, and the physical facts of the latency feed it relies on, checked against the real classes.
 */
public class PeerReplyRecordTest
{
    private static InetAddressAndPort a;
    private static InetAddressAndPort b;

    @BeforeClass
    public static void setUp() throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        a = InetAddressAndPort.getByName("127.0.0.2");
        b = InetAddressAndPort.getByName("127.0.0.3");
    }

    // ---- facts of the feed (design section 7) ----

    /** Only read callbacks feed the hub: writes never do, so the record sees read replies only. */
    @Test
    public void factOnlyReadCallbacksFeedTheHub()
    {
        assertTrue(Mockito.mock(ReadCallback.class, Mockito.CALLS_REAL_METHODS).trackLatencyForSnitch());
        assertFalse(Mockito.mock(AbstractWriteResponseHandler.class, Mockito.CALLS_REAL_METHODS).trackLatencyForSnitch());
    }

    /** Reply times are taken with approxTime on both ends: about 2 ms resolution by default. */
    @Test
    public void factReplyTimesHaveTheApproximateClockResolution()
    {
        assertEquals("2", org.apache.cassandra.config.CassandraRelevantProperties.APPROXIMATE_TIME_PRECISION_MS.getDefaultValue());
        assertEquals(MILLISECONDS.toNanos(2), MonotonicClock.Global.approxTime.error());
    }

    /** The source tag reaches every subscriber, and the snitch still receives every sample, of every source. */
    @Test
    public void factSnitchReceivesExactlyWhatItDidAndSourcesReachTheRecord() throws Exception
    {
        LatencySubscribers hub = new LatencySubscribers();
        List<String> snitch = new ArrayList<>();
        DynamicEndpointSnitch des = Mockito.mock(DynamicEndpointSnitch.class);
        Mockito.doAnswer(inv -> snitch.add(inv.getArgument(0) + "/" + inv.getArgument(1)))
               .when(des).receiveTiming(Mockito.any(), Mockito.anyLong(), Mockito.any());
        Mockito.doCallRealMethod().when(des).receive(Mockito.any(), Mockito.anyLong(), Mockito.any(), Mockito.any());
        PeerReplyRecorder recorder = new PeerReplyRecorder();
        recorder.enableForTest();
        hub.subscribe(des);
        hub.subscribe(recorder);
        long t = 1;
        for (Source s : Source.values())
            hub.add(a, t++, MILLISECONDS, s);
        ReadCallback<?, ?> read = Mockito.mock(ReadCallback.class, Mockito.CALLS_REAL_METHODS);
        AbstractWriteResponseHandler<?> write = Mockito.mock(AbstractWriteResponseHandler.class, Mockito.CALLS_REAL_METHODS);
        hub.maybeAdd(read, b, 7, MILLISECONDS, Source.READ_REPLY);
        hub.maybeAdd(write, b, 8, MILLISECONDS, Source.READ_REPLY);
        List<String> expected = new ArrayList<>();
        for (int i = 1; i <= Source.values().length; i++)
            expected.add(a + "/" + i);
        expected.add(b + "/7");
        assertEquals(expected, snitch);

        PeerReplyRecorder.Counters ca = recorder.peers().get(a);
        assertEquals(1, total(ca));                                                  // READ_REPLY only
        assertEquals(1, ca.replies(PeerReplyRecorder.bucket(1000)));
        assertEquals(1, ca.ranges());
        assertEquals(1, ca.timeouts());                                              // apart from reply times
        assertEquals(1, total(recorder.peers().get(b)));
    }

    @Test
    public void localAndAccordSamplesAreIgnored()
    {
        PeerReplyRecorder recorder = new PeerReplyRecorder();
        recorder.enableForTest();
        recorder.receive(a, 5, MILLISECONDS, Source.LOCAL);
        recorder.receive(a, 5, MILLISECONDS, Source.ACCORD);
        assertNull(recorder.peers().get(a));
        recorder.stop();
        recorder.receive(a, 5, MILLISECONDS, Source.READ_REPLY); // stopped: nothing recorded
        assertNull(recorder.peers().get(a));
    }

    // ---- recorder ----

    @Test
    public void bucketsCoverEveryValueWithinTwelvePercent()
    {
        for (long v = 256; v < (1L << 24); v += Math.max(1, v / 97))
        {
            int bucket = PeerReplyRecorder.bucket(v);
            assertTrue(v + " in " + bucket, PeerReplyRecorder.lowerBound(bucket) <= v && v < PeerReplyRecorder.lowerBound(bucket + 1));
            double err = Math.abs(PeerReplyRecorder.middle(bucket) - v) / v;
            assertTrue(v + ": " + err, err <= 0.12);
        }
        assertEquals(0, PeerReplyRecorder.bucket(0));
        assertEquals(0, PeerReplyRecorder.bucket(255));
        assertEquals(1, PeerReplyRecorder.bucket(256));
        assertEquals(PeerReplyRecorder.BUCKETS - 1, PeerReplyRecorder.bucket(1L << 24));
        assertEquals(PeerReplyRecorder.BUCKETS - 1, PeerReplyRecorder.bucket(Long.MAX_VALUE));
    }

    @Test
    public void concurrentRepliesAreAllCounted() throws Exception
    {
        PeerReplyRecorder recorder = new PeerReplyRecorder();
        recorder.enableForTest();
        int threads = 8, each = 100_000;
        List<Thread> ts = new ArrayList<>();
        for (int i = 0; i < threads; i++)
        {
            int k = i;
            Thread t = new Thread(() -> {
                for (int j = 0; j < each; j++)
                    recorder.receive(j % 2 == 0 ? a : b, 1000L * (1 + (j + k) % 40), TimeUnit.MICROSECONDS, Source.READ_REPLY);
            });
            ts.add(t);
            t.start();
        }
        for (Thread t : ts)
            t.join();
        assertEquals((long) threads * each, total(recorder.peers().get(a)) + total(recorder.peers().get(b)));
    }

    private static long total(PeerReplyRecorder.Counters c)
    {
        long n = 0;
        for (int i = 0; i < PeerReplyRecorder.BUCKETS; i++)
            n += c.replies(i);
        return n;
    }

    // ---- sensor window and history ----

    private static void replies(PeerReplyRecorder recorder, InetAddressAndPort peer, int n, long micros)
    {
        for (int i = 0; i < n; i++)
            recorder.receive(peer, micros, TimeUnit.MICROSECONDS, Source.READ_REPLY);
    }

    @Test
    public void windowMedianCountAndHistory()
    {
        AutonomicConfig.PeerLatencyConfig cfg = new AutonomicConfig.PeerLatencyConfig();
        PeerReplyRecorder recorder = new PeerReplyRecorder();
        recorder.enableForTest();
        PeerLatencySensor.Track t = new PeerLatencySensor.Track();
        long now = 1_000_000;
        // start-up: one slow reply; it does not seed the history (fewer than interval_min_samples)
        replies(recorder, a, 1, 170_000);
        t.advance(recorder.peers().get(a), now, 120_000);
        t.learn(false, cfg);
        assertTrue(Double.isNaN(t.baselineMicros));
        assertEquals(1, t.samples());
        // 3 ms replies for 6 intervals: history established near 3 ms
        for (int i = 0; i < 6; i++)
        {
            now += 10_000;
            replies(recorder, a, 50, 3_000);
            t.advance(recorder.peers().get(a), now, 120_000);
            t.learn(false, cfg);
        }
        assertEquals(3_000, t.establishedBaseline(cfg), 3_000 * 0.12);
        assertEquals(301, t.samples());
        assertEquals(3_000, t.p50(), 3_000 * 0.12);
        // slow: the history is frozen
        double before = t.establishedBaseline(cfg);
        for (int i = 0; i < 3; i++)
        {
            now += 10_000;
            replies(recorder, a, 50, 34_000);
            t.advance(recorder.peers().get(a), now, 120_000);
            t.learn(true, cfg);
        }
        assertEquals(before, t.establishedBaseline(cfg), 0);
        // the window forgets intervals older than 120 s
        now += 130_000;
        t.advance(recorder.peers().get(a), now, 120_000);
        assertEquals(0, t.samples());
        assertTrue(Double.isNaN(t.p50()));
    }

    /** A peer that turns slow and is then avoided gets a few slow replies: the newest replies show it at once. */
    @Test
    public void recentMedianFollowsTheNewestRepliesNotTheWholeWindow()
    {
        PeerReplyRecorder recorder = new PeerReplyRecorder();
        recorder.enableForTest();
        PeerLatencySensor.Track t = new PeerLatencySensor.Track();
        long now = 0;
        for (int i = 0; i < 6; i++)
        {
            now += 10_000;
            replies(recorder, a, 300, 3_000);
            t.advance(recorder.peers().get(a), now, 120_000);
        }
        now += 10_000;
        replies(recorder, a, 10, 34_000);
        t.advance(recorder.peers().get(a), now, 120_000);
        assertEquals(3_000, t.p50(), 3_000 * 0.12);
        assertEquals(34_000, t.recentP50(8), 34_000 * 0.12);
        // fewer than 8 in the newest interval: the one before is added
        now += 10_000;
        replies(recorder, a, 3, 34_000);
        t.advance(recorder.peers().get(a), now, 120_000);
        assertEquals(34_000, t.recentP50(8), 34_000 * 0.12);
        assertEquals(1813, t.samples());
    }

    /** The history is a plain mean until established: a slow first interval does not dominate it. */
    @Test
    public void historyIsAPlainMeanUntilEstablished()
    {
        AutonomicConfig.PeerLatencyConfig cfg = new AutonomicConfig.PeerLatencyConfig();
        PeerReplyRecorder recorder = new PeerReplyRecorder();
        recorder.enableForTest();
        PeerLatencySensor.Track t = new PeerLatencySensor.Track();
        long now = 0;
        for (int i = 0; i < 6; i++)
        {
            now += 10_000;
            replies(recorder, a, 50, i == 0 ? 170_000 : 3_000);
            t.advance(recorder.peers().get(a), now, 120_000);
            t.learn(false, cfg);
        }
        double mean = (PeerReplyRecorder.middle(PeerReplyRecorder.bucket(170_000)) + 5 * PeerReplyRecorder.middle(PeerReplyRecorder.bucket(3_000))) / 6;
        assertEquals(mean, t.establishedBaseline(cfg), 1);
        assertTrue(t.establishedBaseline(cfg) < 40_000);
    }

    /**
     * End to end from the feed: timeouts recorded as TIMEOUT reach min_timeouts and make the peer slow only when they are
     * well above the other peer's; timeouts on every peer (this node overloaded) make no peer slow.
     */
    @Test
    public void timeoutPathFromTheFeedToTheVerdict()
    {
        AutonomicConfig.PeerLatencyConfig cfg = new AutonomicConfig.PeerLatencyConfig();
        PeerLatencyRule rule = new PeerLatencyRule(cfg);
        for (boolean everyPeer : new boolean[]{ false, true })
        {
            PeerReplyRecorder recorder = new PeerReplyRecorder();
            recorder.enableForTest();
            Map<InetAddressAndPort, PeerLatencySensor.Track> tracks = new HashMap<>();
            long now = 0;
            for (int i = 0; i < 6; i++)
            {
                now += 10_000;
                for (InetAddressAndPort p : new InetAddressAndPort[]{ a, b })
                {
                    replies(recorder, p, 50, 3_000);
                    if (p == b || everyPeer)
                        for (int k = 0; k < (i == 5 ? 100 : 0); k++)
                            LatencySubscribersFeed.timeout(recorder, p);
                    PeerLatencySensor.Track t = tracks.computeIfAbsent(p, x -> new PeerLatencySensor.Track());
                    t.advance(recorder.peers().get(p), now, 120_000);
                    t.learn(false, cfg);
                }
            }
            Map<InetAddressAndPort, PeerLatencyRule.Input> inputs = new HashMap<>();
            long approxNow = recorder.peers().get(a).newestNanos();
            for (InetAddressAndPort p : tracks.keySet())
                inputs.put(p, PeerLatencySensor.input(tracks.get(p), recorder.peers().get(p), approxNow, cfg));
            assertEquals(100, inputs.get(b).timeouts, 0);
            assertEquals(400, inputs.get(b).attempts, 0);
            Map<InetAddressAndPort, PeerLatencyRule.Verdict> v = rule.judge(inputs);
            assertEquals(PeerLatencyRule.State.HEALTHY, v.get(a).state);
            assertEquals(everyPeer ? PeerLatencyRule.State.HEALTHY : PeerLatencyRule.State.SLOW, v.get(b).state);
        }
    }

    /** Feeds a timeout the way {@code RequestCallbacks.onExpired} does, through a hub. */
    private static final class LatencySubscribersFeed
    {
        static void timeout(PeerReplyRecorder recorder, InetAddressAndPort peer)
        {
            LatencySubscribers hub = new LatencySubscribers();
            hub.subscribe(recorder);
            hub.add(peer, 5_000, MILLISECONDS, Source.TIMEOUT);
        }
    }

    @Test
    public void timeoutsAreCountedApartInTheWindow()
    {
        PeerReplyRecorder recorder = new PeerReplyRecorder();
        recorder.enableForTest();
        PeerLatencySensor.Track t = new PeerLatencySensor.Track();
        recorder.receive(a, 5_000, MILLISECONDS, Source.TIMEOUT);
        recorder.receive(a, 5_000, MILLISECONDS, Source.TIMEOUT);
        replies(recorder, a, 4, 3_000);
        t.advance(recorder.peers().get(a), 10_000, 120_000);
        assertEquals(2, t.timeouts());
        assertEquals(4, t.samples());
        assertEquals(3_000, t.p50(), 3_000 * 0.12);
        // a peer that goes down loses its window
        t.clearWindow(recorder.peers().get(a));
        assertEquals(0, t.timeouts());
        assertEquals(0, t.samples());
    }

    @Test
    public void sensorInputMarksStalePeersByAge()
    {
        AutonomicConfig.PeerLatencyConfig cfg = new AutonomicConfig.PeerLatencyConfig();
        PeerReplyRecorder recorder = new PeerReplyRecorder();
        recorder.enableForTest();
        PeerLatencySensor.Track t = new PeerLatencySensor.Track();
        replies(recorder, a, 20, 3_000);
        t.advance(recorder.peers().get(a), 10_000, 120_000);
        long newest = recorder.peers().get(a).newestNanos();
        PeerLatencyRule.Input in = PeerLatencySensor.input(t, recorder.peers().get(a), newest + MILLISECONDS.toNanos(130_000), cfg);
        assertEquals(130_000, in.newestAgeMillis, 1);
        assertFalse(new PeerLatencyRule(cfg).comparable(in));
    }

    // ---- gossiped opinions ----

    @Test
    public void opinionsRoundTripSlowFirstAndBounded()
    {
        Map<String, Character> m = new HashMap<>();
        for (int i = 0; i < 100; i++)
            m.put(new UUID(0, i).toString(), i == 57 ? 'S' : 'H');
        m.put("127.0.0.9:7000", 'H');
        String body = PeerLatencySensor.Opinions.format(m);
        assertTrue(body.length() <= PeerLatencySensor.MAX_OPINION_BYTES);
        assertTrue(body.startsWith(new UUID(0, 57) + ":S"));
        PeerLatencySensor.Opinions parsed = PeerLatencySensor.Opinions.parse("v1 12345 " + body);
        assertEquals(12345, parsed.atMillis);
        assertEquals(Character.valueOf('S'), parsed.byPeer.get(new UUID(0, 57).toString()));
        assertEquals(Character.valueOf('H'), parsed.byPeer.get("127.0.0.9:7000"));
        assertNull(PeerLatencySensor.Opinions.parse("v2 1 x:S"));
        assertNull(PeerLatencySensor.Opinions.parse("v1 x"));
        assertTrue(PeerLatencySensor.Opinions.parse("v1 5").byPeer.isEmpty());
    }

    /** A healthy opinion needs a fresh reply; a slow one stands while the window holds it. */
    @Test
    public void healthyOpinionNeedsAFreshReply()
    {
        AutonomicConfig.PeerLatencyConfig cfg = new AutonomicConfig.PeerLatencyConfig();
        PeerLatencyRule rule = new PeerLatencyRule(cfg);
        Map<String, PeerLatencyRule.Input> peers = new HashMap<>();
        peers.put("x", new PeerLatencyRule.Input(6_600, 1_726, 40_000, 3_800, 0, 1_727));   // mixed interval, then avoided
        peers.put("y", new PeerLatencyRule.Input(3_800, 5_000, 50, 3_800, 0, 5_000));
        PeerLatencyRule.Verdict vx = rule.judge("x", peers);
        assertEquals(PeerLatencyRule.State.HEALTHY, vx.state);
        assertNull(PeerLatencySensor.opinion(vx, peers.get("x")));
        assertEquals(Character.valueOf('H'), PeerLatencySensor.opinion(rule.judge("y", peers), peers.get("y")));
        peers.put("x", new PeerLatencyRule.Input(36_600, 1_726, 100_000, 3_800, 0, 1_727));  // slow, then avoided
        assertEquals(Character.valueOf('S'), PeerLatencySensor.opinion(rule.judge("x", peers), peers.get("x")));
    }

    /** X2 is reserved for the opinions; X1 is BasePurge's. */
    @Test
    public void opinionStateIsX2AndNotBasePurges()
    {
        assertEquals(ApplicationState.X2, PeerLatencySensor.OPINIONS_STATE);
        assertFalse(PeerLatencySensor.OPINIONS_STATE == org.apache.cassandra.autonomic.layout.BasePurge.PUBLISHED_STATE);
    }

    @Test
    public void nanosecondsAreRecordedAsMicroseconds()
    {
        PeerReplyRecorder recorder = new PeerReplyRecorder();
        recorder.enableForTest();
        recorder.receive(a, 34_000_000, NANOSECONDS, Source.READ_REPLY);
        assertEquals(1, recorder.peers().get(a).replies(PeerReplyRecorder.bucket(34_000)));
    }
}
