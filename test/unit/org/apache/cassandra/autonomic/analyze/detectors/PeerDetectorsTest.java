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

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.autonomic.analyze.Detector;
import org.apache.cassandra.autonomic.analyze.ThresholdDetector;
import org.apache.cassandra.autonomic.config.AutonomicConfig;
import org.apache.cassandra.autonomic.knowledge.InMemoryKnowledgeView;
import org.apache.cassandra.autonomic.knowledge.ObservationStore;
import org.apache.cassandra.autonomic.model.Diagnosis;
import org.apache.cassandra.autonomic.model.Observation;
import org.apache.cassandra.autonomic.model.Severity;
import org.apache.cassandra.autonomic.model.SignalId;
import org.apache.cassandra.autonomic.model.Subject;
import org.apache.cassandra.autonomic.monitor.sensors.PeerLatencyRule;
import org.apache.cassandra.autonomic.monitor.sensors.Signals;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** node_imbalance, degraded_peer and degraded_self with synthetic peer signals. */
public class PeerDetectorsTest
{
    private static final long TICK = 15_000;
    private static final long GIB = 1L << 30;
    private static final Subject[] PEERS = { Subject.peer("p1"), Subject.peer("p2"), Subject.peer("p3"), Subject.peer("p4") };

    private ObservationStore store;
    private long now;
    private InMemoryKnowledgeView view;

    @Before
    public void setUp()
    {
        store = new ObservationStore(32, 1000);
        now = 1_000_000;
        view = new InMemoryKnowledgeView(store, () -> now);
    }

    private void put(SignalId signal, Subject subject, double value)
    {
        store.accept(new Observation(signal, subject, now, value));
    }

    private static Map<String, Object> opts(Object... kv)
    {
        Map<String, Object> m = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2)
            m.put((String) kv[i], kv[i + 1]);
        return m;
    }

    /** One tick: a fresh sample of {@code signal} for each peer, then one evaluation. */
    private List<Diagnosis> tick(Detector d, SignalId signal, double... perPeer)
    {
        now += TICK;
        for (int i = 0; i < perPeer.length; i++)
            put(signal, PEERS[i], perPeer[i]);
        return d.analyze(view);
    }

    // ---- node_imbalance ----

    @Test
    public void imbalancedPeerIsNamedAfterPersistence()
    {
        Detector d = NodeImbalanceDetector.fromConfig(opts("for_evaluations", 2));
        // mean = 5 GiB, p4 at 8 GiB is 1.6x
        assertTrue(tick(d, Signals.PEER_LOAD_BYTES, 4 * GIB, 4 * GIB, 4 * GIB, 8 * GIB).isEmpty());
        List<Diagnosis> out = tick(d, Signals.PEER_LOAD_BYTES, 4 * GIB, 4 * GIB, 4 * GIB, 8 * GIB);
        assertEquals(1, out.size());
        Diagnosis x = out.get(0);
        assertEquals("node_imbalance", x.type);
        assertEquals(PEERS[3], x.subject);
        assertEquals(Severity.WARN, x.severity);
        assertEquals("p4", x.evidence.get("peer"));
        assertEquals("false", x.evidence.get("local"));
        assertEquals(Long.toString(8 * GIB), x.evidence.get("peer.load_bytes"));
        assertEquals(Long.toString(5 * GIB), x.evidence.get("mean_peer_load_bytes"));
    }

    @Test
    public void localNodeCanBeTheOutlier()
    {
        ThresholdDetector d = new NodeImbalanceDetector(ThresholdDetector.Settings.above(1.5), 3, GIB, () -> "p1");
        List<Diagnosis> out = tick(d, Signals.PEER_LOAD_BYTES, 12 * GIB, 4 * GIB, 4 * GIB);
        assertTrue(out.isEmpty());
        for (int i = 0; i < 3; i++)
            out = tick(d, Signals.PEER_LOAD_BYTES, 12 * GIB, 4 * GIB, 4 * GIB);
        assertEquals(1, out.size());
        assertEquals(PEERS[0], out.get(0).subject);
        assertEquals("true", out.get(0).evidence.get("local"));
        assertTrue(out.get(0).summary.startsWith("This node"));
    }

    @Test
    public void balancedOrSmallOrTooFewPeersDoNotTrigger()
    {
        Detector d = NodeImbalanceDetector.fromConfig(opts("for_evaluations", 1));
        assertTrue(tick(d, Signals.PEER_LOAD_BYTES, 5 * GIB, 5 * GIB, 6 * GIB, 6 * GIB).isEmpty());
        // large ratio but mean under min_load_bytes
        assertTrue(tick(d, Signals.PEER_LOAD_BYTES, 1000, 1000, 1000, 9000).isEmpty());
        // only two peers
        now += 200_000; // earlier samples of the other peers are stale
        assertTrue(tick(d, Signals.PEER_LOAD_BYTES, 2 * GIB, 20 * GIB).isEmpty());
    }

    @Test
    public void deadPeerIsIgnoredAndClears()
    {
        Detector d = NodeImbalanceDetector.fromConfig(opts("for_evaluations", 1));
        assertEquals(1, tick(d, Signals.PEER_LOAD_BYTES, 4 * GIB, 4 * GIB, 4 * GIB, 12 * GIB).size());
        now += TICK;
        for (int i = 0; i < 4; i++)
            put(Signals.PEER_LOAD_BYTES, PEERS[i], i == 3 ? 12 * GIB : 4 * GIB);
        put(Signals.PEER_ALIVE, PEERS[3], 0);
        assertTrue(d.analyze(view).isEmpty());
    }

    // ---- degraded_peer (decision 11: the layer's own reply record; G-3: works from 2 peers) ----

    private static final double MS = 1000;

    private static Detector degradedPeer(Object... kv)
    {
        return DegradedPeerDetector.fromConfig(opts(kv), new AutonomicConfig.PeerLatencyConfig());
    }

    /** A fresh reply record for one peer: median, samples, newest age, history, timeouts. */
    private void reply(Subject peer, double p50Micros, double samples, double ageMs, double baselineMicros, double timeouts)
    {
        put(Signals.PEER_REPLY_SAMPLES, peer, samples);
        if (!Double.isNaN(p50Micros))
            put(Signals.PEER_REPLY_P50_MICROS, peer, p50Micros);
        if (!Double.isNaN(ageMs))
            put(Signals.PEER_REPLY_NEWEST_AGE_MS, peer, ageMs);
        if (!Double.isNaN(baselineMicros))
            put(Signals.PEER_REPLY_BASELINE_MICROS, peer, baselineMicros);
        put(Signals.PEER_READ_TIMEOUTS, peer, timeouts);
        put(Signals.PEER_READ_ATTEMPTS, peer, samples + timeouts);
    }

    /** As {@link #reply}, with range replies among the attempts, or no new attempts at all ({@code attempts} NaN). */
    private void replyWithAttempts(Subject peer, double p50Micros, double samples, double ageMs, double baselineMicros, double timeouts, double attempts)
    {
        put(Signals.PEER_REPLY_SAMPLES, peer, samples);
        if (!Double.isNaN(p50Micros))
            put(Signals.PEER_REPLY_P50_MICROS, peer, p50Micros);
        put(Signals.PEER_REPLY_NEWEST_AGE_MS, peer, ageMs);
        put(Signals.PEER_REPLY_BASELINE_MICROS, peer, baselineMicros);
        put(Signals.PEER_READ_TIMEOUTS, peer, timeouts);
        if (!Double.isNaN(attempts))
            put(Signals.PEER_READ_ATTEMPTS, peer, attempts);
    }

    private void opinions(Subject peer, int slow, int healthy)
    {
        put(Signals.PEER_OPINIONS_SLOW, peer, slow);
        put(Signals.PEER_OPINIONS_HEALTHY, peer, healthy);
    }

    /** 3 nodes: this node sees two peers, p1 healthy at 3 ms, p2 at {@code p2Ms} against its 3 ms history. */
    private List<Diagnosis> threeNodeTick(Detector d, double p2Ms, int agree, int disagree)
    {
        now += TICK;
        reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 0);
        reply(PEERS[1], p2Ms * MS, 100, 50, 3 * MS, 0);
        opinions(PEERS[0], 0, 0);
        opinions(PEERS[1], agree, disagree);
        return d.analyze(view);
    }

    @Test
    public void slowPeerOnThreeNodesUnconfirmedIsInfo()
    {
        Detector d = degradedPeer("for_evaluations", 2);
        assertTrue(threeNodeTick(d, 34, 0, 0).isEmpty());
        List<Diagnosis> out = threeNodeTick(d, 34, 0, 0);
        assertEquals(1, out.size());
        Diagnosis x = out.get(0);
        assertEquals("degraded_peer", x.type);
        assertEquals(PEERS[1], x.subject);
        assertEquals(Severity.INFO, x.severity);
        assertEquals("unconfirmed", x.evidence.get("confirmation"));
        assertEquals(0.5, x.confidence, 0);
        assertEquals("11.33", x.evidence.get("own_ratio").split(" ")[0]);
        assertEquals("34000", x.evidence.get("peer.reply_p50_micros"));
    }

    @Test
    public void confirmedSlowPeerIsWarnOrCritical()
    {
        Detector d = degradedPeer("for_evaluations", 1);
        List<Diagnosis> out = threeNodeTick(d, 12, 1, 0); // 4x own, 4x other, 9 ms excess: slowness 1.33
        assertEquals(1, out.size());
        assertEquals(Severity.WARN, out.get(0).severity);
        assertEquals("confirmed", out.get(0).evidence.get("confirmation"));
        out = threeNodeTick(d, 34, 1, 0);                    // slowness 3.78
        assertEquals(Severity.CRITICAL, out.get(0).severity);
    }

    @Test
    public void contradictedSlowPeerIsNotRaised()
    {
        Detector d = degradedPeer("for_evaluations", 1);
        assertTrue(threeNodeTick(d, 34, 0, 1).isEmpty());
        assertTrue(threeNodeTick(d, 34, 1, 2).isEmpty());
    }

    @Test
    public void unknownPeersAreNeverSlow()
    {
        Detector d = degradedPeer("for_evaluations", 1);
        // the 9-node false positive: one slow start-up reply, then no reads (count 1, old)
        now += TICK;
        reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 0);
        reply(PEERS[1], 3 * MS, 100, 50, 3 * MS, 0);
        reply(PEERS[2], 170 * MS, 1, 230_000, Double.NaN, 0);
        assertTrue(d.analyze(view).isEmpty());
        // enough samples but the newest is older than the window
        now += TICK;
        reply(PEERS[2], 170 * MS, 50, 121_000, 3 * MS, 0);
        assertTrue(d.analyze(view).isEmpty());
        // fresh and many, but no established history (another peer: a history once emitted stays established)
        now += TICK;
        reply(PEERS[3], 170 * MS, 50, 100, Double.NaN, 0);
        assertTrue(d.analyze(view).isEmpty());
        // fresh with history, but too few samples
        now += TICK;
        reply(PEERS[2], 170 * MS, 7, 100, 3 * MS, 0);
        assertTrue(d.analyze(view).isEmpty());
    }

    @Test
    public void noComparisonPeerOrSlowObserverOrSmallExcessDoNotTrigger()
    {
        Detector d = degradedPeer("for_evaluations", 1);
        // only one known peer: nothing to compare with
        now += TICK;
        reply(PEERS[1], 34 * MS, 100, 50, 3 * MS, 0);
        assertTrue(d.analyze(view).isEmpty());
        // this node is slow: every peer is 10x its history, none above the others
        now += TICK;
        reply(PEERS[0], 30 * MS, 100, 50, 3 * MS, 0);
        reply(PEERS[1], 34 * MS, 100, 50, 3 * MS, 0);
        assertTrue(d.analyze(view).isEmpty());
        // 4x own and 4x others, but only 3 ms above history: below the 2 ms clock resolution margin
        now += TICK;
        reply(PEERS[0], 1 * MS, 100, 50, 1 * MS, 0);
        reply(PEERS[1], 4 * MS, 100, 50, 1 * MS, 0);
        assertTrue(d.analyze(view).isEmpty());
    }

    @Test
    public void timeoutsAloneMakeAPeerSlow()
    {
        Detector d = degradedPeer("for_evaluations", 1);
        now += TICK;
        reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 0);
        reply(PEERS[1], Double.NaN, 0, Double.NaN, 3 * MS, 10);
        List<Diagnosis> out = d.analyze(view);
        assertEquals(1, out.size());
        assertEquals(PEERS[1], out.get(0).subject);
        assertEquals("10", out.get(0).evidence.get("peer.read_timeouts"));
        // 2 timeouts out of 102 attempts, replies at the history: healthy, and the diagnosis clears
        now += TICK;
        reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 0);
        reply(PEERS[1], 3 * MS, 100, 50, 3 * MS, 2);
        assertTrue(d.analyze(view).isEmpty());
    }

    @Test
    public void openDiagnosisIsHeldWhileThePeerIsAvoidedThenClears()
    {
        DegradedPeerDetector d = new DegradedPeerDetector(ThresholdDetector.Settings.above(1.0), new PeerLatencyRule(new AutonomicConfig.PeerLatencyConfig()), () -> 60_000);
        for (int i = 0; i < 3; i++)
            assertTrue(threeNodeTick(d, 34, 0, 0).isEmpty());
        assertEquals(1, threeNodeTick(d, 34, 0, 0).size());
        // routing stops sending reads: the record has 2 recent samples, so the peer is unknown
        for (int i = 0; i < 4; i++)
        {
            now += TICK;
            reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 0);
            reply(PEERS[1], 34 * MS, 2, (i + 1) * TICK, 3 * MS, 0);
            List<Diagnosis> out = d.analyze(view);
            assertEquals("held at evaluation " + i, 1, out.size());
            assertTrue(out.get(0).evidence.containsKey("held"));
        }
        // after the hold (60 s here) the measurement is missing and the diagnosis clears after for_evaluations
        int open = 0;
        for (int i = 0; i < 6; i++)
        {
            now += TICK;
            reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 0);
            reply(PEERS[1], 34 * MS, 2, 100_000, 3 * MS, 0);
            open = d.analyze(view).size();
        }
        assertEquals(0, open);
    }

    @Test
    public void nineNodesHealthyClusterWithAStuckSnitchPeerRaisesNothing()
    {
        Detector d = degradedPeer("for_evaluations", 1);
        Subject[] peers = new Subject[8];
        for (int i = 0; i < 8; i++)
            peers[i] = Subject.peer("n" + (i + 2));
        for (int t = 0; t < 6; t++)
        {
            now += TICK;
            for (int i = 0; i < 8; i++)
            {
                if (i == 0) // the stuck snitch peer: score 1.0 from one start-up reply, no reads since
                {
                    put(Signals.PEER_SNITCH_SCORE, peers[i], 1.0);
                    reply(peers[i], 172 * MS, 0, 230_000 + t * TICK, Double.NaN, 0);
                }
                else
                {
                    put(Signals.PEER_SNITCH_SCORE, peers[i], 0.04);
                    reply(peers[i], (4 + i) * MS, 200, 30, (4 + i) * MS, 0);
                }
            }
            assertTrue(d.analyze(view).isEmpty());
        }
    }

    // ---- review findings (2026-12-05) ----

    /** This node overloaded: its callbacks expire for every peer. No peer is slow, and degraded_self is raised. */
    @Test
    public void timeoutsOnEveryPeerMakeNoPeerSlowAndBlameThisNode()
    {
        Detector peer = degradedPeer("for_evaluations", 1);
        Detector self = self("for_evaluations", 1);
        for (int i = 0; i < 2; i++)
        {
            now += TICK;
            put(Signals.CLIENT_READ_LATENCY_P99_MICROS, Subject.node(), 120_000);
            reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 40);
            reply(PEERS[1], 3 * MS, 100, 50, 3 * MS, 40);
            assertTrue(peer.analyze(view).isEmpty());
        }
        List<Diagnosis> out = self.analyze(view);
        assertEquals(1, out.size());
        assertEquals("degraded_self", out.get(0).type);
    }

    /** One peer timing out well above the other is still slow on timeouts. */
    @Test
    public void timeoutsWellAboveTheOtherPeerMakeItSlow()
    {
        Detector d = degradedPeer("for_evaluations", 1);
        now += TICK;
        reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 2);
        reply(PEERS[1], 3 * MS, 100, 50, 3 * MS, 40);
        List<Diagnosis> out = d.analyze(view);
        assertEquals(1, out.size());
        assertEquals(PEERS[1], out.get(0).subject);
    }

    /** Range replies count as attempts: 3 timeouts among 100 range scans are not a slow peer. */
    @Test
    public void rangeRepliesCountAsAttempts()
    {
        Detector d = degradedPeer("for_evaluations", 1);
        now += TICK;
        reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 0);
        replyWithAttempts(PEERS[1], Double.NaN, 0, 50, 3 * MS, 3, 103);
        assertTrue(d.analyze(view).isEmpty());
    }

    /** A slow verdict the other nodes contradict does not excuse this node. */
    @Test
    public void contradictedSlowPeerDoesNotWithholdDegradedSelf()
    {
        Detector d = self("for_evaluations", 1);
        now += TICK;
        put(Signals.CLIENT_READ_LATENCY_P99_MICROS, Subject.node(), 120_000);
        reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 0);
        reply(PEERS[1], 34 * MS, 100, 50, 3 * MS, 0);
        opinions(PEERS[1], 0, 1);
        assertEquals(1, d.analyze(view).size());
    }

    /** Observations count once per interval with new attempts: a refreshed record without new replies is not new. */
    @Test
    public void persistenceCountsOnlyIntervalsWithNewReplies()
    {
        Detector d = degradedPeer("for_evaluations", 2);
        now += TICK;
        reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 0);
        replyWithAttempts(PEERS[1], 34 * MS, 10, 50, 3 * MS, 0, 10);  // a few slow replies, then routing avoids it
        assertTrue(d.analyze(view).isEmpty());
        for (int i = 0; i < 4; i++)
        {
            now += TICK;
            reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 0);
            replyWithAttempts(PEERS[1], 34 * MS, 10, 50 + (i + 1) * TICK, 3 * MS, 0, Double.NaN);
            assertTrue("evaluation " + i, d.analyze(view).isEmpty());
        }
    }

    /** A confirmed diagnosis stays WARN while held, after the other nodes stop opining. */
    @Test
    public void confirmedDiagnosisKeepsItsSeverityWhileHeld()
    {
        DegradedPeerDetector d = new DegradedPeerDetector(ThresholdDetector.Settings.fromConfig(opts("for_evaluations", 1), "slowness", 1.0),
                                                          new PeerLatencyRule(new AutonomicConfig.PeerLatencyConfig()), () -> 600_000);
        assertEquals(Severity.WARN, threeNodeTick(d, 12, 1, 0).get(0).severity);
        now += TICK;
        reply(PEERS[0], 3 * MS, 100, 50, 3 * MS, 0);
        replyWithAttempts(PEERS[1], 12 * MS, 2, TICK, 3 * MS, 0, Double.NaN);
        opinions(PEERS[1], 0, 0);
        List<Diagnosis> out = d.analyze(view);
        assertEquals(1, out.size());
        assertTrue(out.get(0).evidence.containsKey("held"));
        assertEquals(Severity.WARN, out.get(0).severity);
    }

    @Test
    public void retiredKeysAreIgnored()
    {
        Detector d = degradedPeer("score_ratio", 2.0, "min_peers", 3, "for_evaluations", 1);
        assertEquals(1, threeNodeTick(d, 34, 0, 0).size());
    }

    // ---- degraded_self ----

    private Detector self(Object... kv)
    {
        return DegradedSelfDetector.fromConfig(opts(kv), LatencySloTest.operatorSlo(), new AutonomicConfig.PeerLatencyConfig()); // 50ms read, 20ms write
    }

    private List<Diagnosis> selfTick(Detector d, double readP99, double... peerP50Ms)
    {
        now += TICK;
        put(Signals.CLIENT_READ_LATENCY_P99_MICROS, Subject.node(), readP99);
        for (int i = 0; i < peerP50Ms.length; i++)
            reply(PEERS[i], peerP50Ms[i] * MS, 100, 50, 3 * MS, 0);
        return d.analyze(view);
    }

    @Test
    public void degradedSelfWhenSlowAndPeersLookHealthy()
    {
        Detector d = self("for_evaluations", 2);
        assertTrue(selfTick(d, 120_000, 3, 3).isEmpty());
        List<Diagnosis> out = selfTick(d, 120_000, 3, 3);
        assertEquals(1, out.size());
        Diagnosis x = out.get(0);
        assertEquals("degraded_self", x.type);
        assertEquals(Subject.node(), x.subject);
        assertEquals(Severity.CRITICAL, x.severity); // 2.4x SLO
        assertEquals("0", x.evidence.get("peers_slow"));
        assertEquals("2", x.evidence.get("peers_known"));
        assertTrue(x.evidence.get("client.read_latency_p99_micros").startsWith("120000 us"));
    }

    @Test
    public void notBlamedWhenAPeerIsTheLikelyCauseOrWhenWithinSlo()
    {
        Detector d = self("for_evaluations", 1, "score_ratio", 2.0);
        assertTrue(selfTick(d, 120_000, 3, 34).isEmpty()); // a slow peer explains it (2 peers suffice now)
        now += 200_000;
        assertTrue(selfTick(d, 120_000).isEmpty());        // no known peer to compare with
        assertTrue(selfTick(d, 20_000, 3, 3).isEmpty());   // fast enough
    }

    @Test
    public void buildRegistersPeerDetectors()
    {
        AutonomicConfig c = new AutonomicConfig();
        c.detectors.put("node_imbalance", opts("enabled", false));
        List<Detector> built = Detectors.build(c);
        assertEquals(11, built.size());
        assertTrue(built.stream().noneMatch(x -> x.name().equals("node_imbalance")));
        assertTrue(built.stream().anyMatch(x -> x.name().equals("cache_miss_pressure")));
        assertTrue(built.stream().anyMatch(x -> x.name().equals("degraded_peer")));
        assertTrue(built.stream().anyMatch(x -> x.name().equals("degraded_self")));
    }
}
