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

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalDouble;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.autonomic.analyze.ThresholdDetector;
import org.apache.cassandra.autonomic.knowledge.KnowledgeView;
import org.apache.cassandra.autonomic.model.SignalId;
import org.apache.cassandra.autonomic.model.Subject;
import org.apache.cassandra.autonomic.monitor.sensors.PeerLatencyRule;
import org.apache.cassandra.autonomic.monitor.sensors.Signals;

/**
 * Base of the detectors that compare a peer with the other peers. Load and liveness come from gossip through
 * {@code PeerSensor}; peer reply times come from the layer's own record ({@code PeerLatencySensor}, decision 11),
 * not from the dynamic snitch score, which is a routing heuristic. Gossiped LOAD is refreshed by the peer about once a minute and the sensor re-emits the
 * last value on every collection, so a peer value can be older than its observation time says. Persistence counts
 * collections, not gossip rounds, and a dead or partitioned peer keeps its last value until gossip drops it. These
 * detectors are therefore slow, approximate signals; they never act on a single reading.
 */
abstract class PeerDetector extends ThresholdDetector
{
    private static final Logger logger = LoggerFactory.getLogger(PeerDetector.class);

    /** Peers needed for a comparison to mean anything. */
    public static final String MIN_PEERS = "min_peers";
    public static final int DEFAULT_MIN_PEERS = 3;

    protected final int minPeers;

    PeerDetector(String name, SignalId signal, Settings settings, int minPeers)
    {
        super(name, name, signal, settings);
        this.minPeers = minPeers;
    }

    static int minPeers(Map<String, Object> options)
    {
        Object o = options == null ? null : options.get(MIN_PEERS);
        return o instanceof Number ? Math.max(2, ((Number) o).intValue()) : DEFAULT_MIN_PEERS;
    }

    /** Values of {@code signal} for the peers gossip considers alive (liveness unknown counts as alive). */
    protected Map<Subject, Double> alivePeerValues(SignalId signal, KnowledgeView knowledge)
    {
        Map<Subject, Double> out = new HashMap<>();
        for (Subject peer : knowledge.subjects(signal))
        {
            if (peer.kind != Subject.Kind.PEER || latestWithin(Signals.PEER_ALIVE, peer, knowledge).orElse(1) <= 0)
                continue;
            OptionalDouble v = latestWithin(signal, peer, knowledge);
            if (v.isPresent() && !Double.isNaN(v.getAsDouble()))
                out.put(peer, v.getAsDouble());
        }
        return out;
    }

    /** Reply-record inputs of the peers gossip considers alive and the record has a sample count for. */
    protected Map<Subject, PeerLatencyRule.Input> replyInputs(KnowledgeView knowledge)
    {
        Map<Subject, PeerLatencyRule.Input> out = new HashMap<>();
        for (Subject peer : knowledge.subjects(Signals.PEER_REPLY_SAMPLES))
        {
            if (peer.kind != Subject.Kind.PEER || latestWithin(Signals.PEER_ALIVE, peer, knowledge).orElse(1) <= 0)
                continue;
            OptionalDouble samples = latestWithin(Signals.PEER_REPLY_SAMPLES, peer, knowledge);
            if (!samples.isPresent())
                continue;
            out.put(peer, new PeerLatencyRule.Input(latestWithin(Signals.PEER_REPLY_P50_MICROS, peer, knowledge).orElse(Double.NaN),
                                                    samples.getAsDouble(),
                                                    latestWithin(Signals.PEER_REPLY_NEWEST_AGE_MS, peer, knowledge).orElse(Double.NaN),
                                                    latestWithin(Signals.PEER_REPLY_BASELINE_MICROS, peer, knowledge).orElse(Double.NaN),
                                                    latestWithin(Signals.PEER_READ_TIMEOUTS, peer, knowledge).orElse(0),
                                                    latestWithin(Signals.PEER_READ_ATTEMPTS, peer, knowledge).orElse(samples.getAsDouble())));
        }
        return out;
    }

    /** Keys of the snitch-based rule (before decision 11): ignored, with one warning naming their replacement. */
    static void warnRetired(String detector, Map<String, Object> options)
    {
        if (options == null)
            return;
        for (String key : new String[]{ "score_ratio", MIN_PEERS })
            if (options.containsKey(key))
                logger.warn("autonomic.detectors.{}.{} is no longer used and is ignored: the slow-peer rule reads the layer's own "
                            + "reply record; see autonomic.peer_latency (window, min_samples, own_ratio, peer_ratio, min_excess, "
                            + "timeout_fraction, min_timeouts)", detector, key);
    }

    protected static double median(Iterable<Double> values)
    {
        double[] a = new double[0];
        int n = 0;
        for (double v : values)
        {
            if (n == a.length)
                a = Arrays.copyOf(a, Math.max(8, n * 2));
            a[n++] = v;
        }
        if (n == 0)
            return Double.NaN;
        Arrays.sort(a, 0, n);
        return n % 2 == 1 ? a[n / 2] : (a[n / 2 - 1] + a[n / 2]) / 2;
    }
}
