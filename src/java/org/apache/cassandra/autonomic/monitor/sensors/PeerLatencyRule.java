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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.cassandra.autonomic.config.AutonomicConfig;

/**
 * The slow-peer rule of FM-CLU-02, shared by {@link PeerLatencySensor} (opinions it gossips, and freezing a slow
 * peer's history) and the detectors. Pure. A peer is <b>unknown</b> without at least {@code min_samples} replies in
 * the window, with a newest reply older than the window, or without an established history; an unknown peer is never
 * slow by latency and is never a comparison peer. A known peer is slow when its recent median is at least
 * {@code own_ratio} times its own history, at least {@code peer_ratio} times the median of the other known peers
 * (at least one is needed), and at least {@code min_excess} above its history. Independently, a peer is slow on
 * timeouts when, in the window, it has at least {@code min_timeouts} read timeouts and its timeout fraction (timeouts
 * over read replies, range replies and timeouts) is at least {@code timeout_fraction} above, and {@code peer_ratio}
 * times, the median fraction of the other peers with at least {@code min_samples} attempts (at least one is needed).
 * A node whose callbacks expire for every peer (itself overloaded) therefore makes no peer slow.
 * <p>
 * {@link Verdict#slowness} is 1.0 at the thresholds: the smallest of the three latency margins, or the timeout margin
 * if larger.
 */
public final class PeerLatencyRule
{
    /** What the record says about one peer. NaN for an absent value. */
    public static final class Input
    {
        public final double p50Micros;
        public final double samples;
        public final double newestAgeMillis;
        public final double baselineMicros;
        public final double timeouts;
        /** Read replies, range replies and timeouts in the window. */
        public final double attempts;

        public Input(double p50Micros, double samples, double newestAgeMillis, double baselineMicros, double timeouts, double attempts)
        {
            this.p50Micros = p50Micros;
            this.samples = samples;
            this.newestAgeMillis = newestAgeMillis;
            this.baselineMicros = baselineMicros;
            this.timeouts = timeouts;
            this.attempts = attempts;
        }

        double timeoutFraction()
        {
            return attempts > 0 && !Double.isNaN(timeouts) ? Math.max(0, timeouts) / attempts : 0;
        }
    }

    public enum State
    {
        UNKNOWN, HEALTHY, SLOW
    }

    public static final class Verdict
    {
        public final State state;
        /** 1.0 at the thresholds; NaN when unknown. */
        public final double slowness;
        public final double ownRatio;
        public final double peerRatio;
        public final double excessMicros;
        public final double othersMedianMicros;
        public final double timeoutMargin;

        Verdict(State state, double slowness, double ownRatio, double peerRatio, double excessMicros, double othersMedianMicros, double timeoutMargin)
        {
            this.state = state;
            this.slowness = slowness;
            this.ownRatio = ownRatio;
            this.peerRatio = peerRatio;
            this.excessMicros = excessMicros;
            this.othersMedianMicros = othersMedianMicros;
            this.timeoutMargin = timeoutMargin;
        }
    }

    private final AutonomicConfig.PeerLatencyConfig config;

    public PeerLatencyRule(AutonomicConfig.PeerLatencyConfig config)
    {
        this.config = config;
    }

    public AutonomicConfig.PeerLatencyConfig config()
    {
        return config;
    }

    public long windowMillis()
    {
        return config.window.toMilliseconds();
    }

    /** Whether the peer's recent median can be used for a comparison (no history needed). */
    public boolean comparable(Input in)
    {
        return !Double.isNaN(in.p50Micros) && in.samples >= config.min_samples
               && !Double.isNaN(in.newestAgeMillis) && in.newestAgeMillis <= windowMillis();
    }

    /** Comparable and with an established history. */
    public boolean known(Input in)
    {
        return comparable(in) && !Double.isNaN(in.baselineMicros) && in.baselineMicros > 0;
    }

    /** Verdicts for every peer in {@code peers}. */
    public <K> Map<K, Verdict> judge(Map<K, Input> peers)
    {
        if (peers.isEmpty())
            return Collections.emptyMap();
        Map<K, Verdict> out = new HashMap<>();
        for (Map.Entry<K, Input> e : peers.entrySet())
            out.put(e.getKey(), judge(e.getKey(), peers));
        return out;
    }

    /** Verdict for {@code peer} against the others in {@code peers}. */
    public <K> Verdict judge(K peer, Map<K, Input> peers)
    {
        Input in = peers.get(peer);
        List<Double> others = new ArrayList<>();
        List<Double> otherFractions = new ArrayList<>();
        for (Map.Entry<K, Input> e : peers.entrySet())
        {
            if (e.getKey().equals(peer))
                continue;
            if (comparable(e.getValue()))
                others.add(e.getValue().p50Micros);
            if (e.getValue().attempts >= config.min_samples)
                otherFractions.add(e.getValue().timeoutFraction());
        }
        double timeoutMargin = timeoutMargin(in, otherFractions);
        double othersMedian = median(others);
        if (!known(in) || others.isEmpty())
        {
            if (timeoutMargin >= 1)
                return new Verdict(State.SLOW, timeoutMargin, Double.NaN, Double.NaN, Double.NaN, othersMedian, timeoutMargin);
            return new Verdict(State.UNKNOWN, Double.NaN, Double.NaN, Double.NaN, Double.NaN, othersMedian, timeoutMargin);
        }
        double own = in.p50Micros / in.baselineMicros;
        double vsPeers = othersMedian > 0 ? in.p50Micros / othersMedian : Double.POSITIVE_INFINITY;
        double excess = in.p50Micros - in.baselineMicros;
        double minExcess = config.min_excess.toMilliseconds() * 1000.0;
        double latency = Math.min(own / config.own_ratio, vsPeers / config.peer_ratio);
        if (minExcess > 0)
            latency = Math.min(latency, excess / minExcess);
        double slowness = Math.max(latency, timeoutMargin);
        return new Verdict(slowness >= 1 ? State.SLOW : State.HEALTHY, slowness, own, vsPeers, excess, othersMedian, timeoutMargin);
    }

    /**
     * Timeouts relative to the timeout thresholds, 1.0 at the thresholds: the smallest of the count margin, the margin
     * above the other peers' median fraction, and the ratio to it. 0 without timeouts or without another peer.
     */
    double timeoutMargin(Input in, List<Double> otherFractions)
    {
        if (Double.isNaN(in.timeouts) || in.timeouts <= 0 || otherFractions.isEmpty() || !(in.attempts > 0))
            return 0;
        double fraction = in.timeoutFraction();
        double others = median(otherFractions);
        double margin = in.timeouts / Math.max(1, config.min_timeouts);
        margin = Math.min(margin, fraction / (config.timeout_fraction + others));
        if (others > 0)
            margin = Math.min(margin, fraction / (config.peer_ratio * others));
        return margin;
    }

    static double median(List<Double> values)
    {
        if (values.isEmpty())
            return Double.NaN;
        List<Double> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        int n = sorted.size();
        return n % 2 == 1 ? sorted.get(n / 2) : (sorted.get(n / 2 - 1) + sorted.get(n / 2)) / 2;
    }
}
