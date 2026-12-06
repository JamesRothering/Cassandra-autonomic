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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.autonomic.config.AutonomicConfig;
import org.apache.cassandra.autonomic.model.ObservationSink;
import org.apache.cassandra.autonomic.model.SignalId;
import org.apache.cassandra.autonomic.model.Subject;
import org.apache.cassandra.autonomic.monitor.Sensor;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.autonomic.monitor.sensors.SensorSupport.emit;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * The layer's own record of peer read reply times (FM-CLU-02, decision 11; also the "no peer explains it" input of
 * FM-CLU-03). Every 10 s it turns the cumulative counters of {@link PeerReplyRecorder} into 10 s intervals and keeps,
 * per peer: the count of read replies over the window ({@code peer_latency.window}), the median of the newest of them
 * (the newest 10 s intervals holding at least {@code min_samples}), the age of the newest reply, read timeouts over
 * the window (counted apart from reply times), and the peer's own history, an exponential average of its 10 s
 * medians (only intervals with at least {@code interval_min_samples} replies; frozen while the peer is slow, so a
 * slow peer does not become its own history). A peer gossip considers down loses its window.
 * <p>
 * It also gossips this node's opinion of each peer ({@link PeerLatencyRule}: S slow, H healthy, unknown omitted) in
 * {@link #OPINIONS_STATE}, and emits how many other live nodes say S and H of each peer, which the detector uses to
 * confirm. Opinions older than the window are ignored (publisher's clock).
 */
public class PeerLatencySensor implements Sensor
{
    private static final Logger logger = LoggerFactory.getLogger(PeerLatencySensor.class);

    /** Reserved for the peer opinions of this sensor, as X1 is for {@code BasePurge}. */
    public static final ApplicationState OPINIONS_STATE = ApplicationState.X2;
    static final String OPINIONS_VERSION = "v1";
    static final int MAX_OPINION_BYTES = 4096;
    static final long REPUBLISH_MILLIS = 60_000;

    private static final Set<SignalId> SIGNALS = Set.of(
        Signals.PEER_REPLY_P50_MICROS, Signals.PEER_REPLY_SAMPLES, Signals.PEER_REPLY_NEWEST_AGE_MS,
        Signals.PEER_REPLY_BASELINE_MICROS, Signals.PEER_READ_TIMEOUTS, Signals.PEER_READ_ATTEMPTS, Signals.PEER_OPINIONS_SLOW,
        Signals.PEER_OPINIONS_HEALTHY);

    /** One 10 s interval of one peer. */
    private static final class Interval
    {
        final long atMillis;
        final long[] replies;
        final long timeouts;
        final long ranges;

        Interval(long atMillis, long[] replies, long timeouts, long ranges)
        {
            this.atMillis = atMillis;
            this.replies = replies;
            this.timeouts = timeouts;
            this.ranges = ranges;
        }

        long count()
        {
            long n = 0;
            for (long v : replies)
                n += v;
            return n;
        }
    }

    /** Window and history of one peer; sensor thread only. */
    @VisibleForTesting
    static final class Track
    {
        /** Host id the history belongs to; a replaced node at the same address starts a new track. */
        String hostId;
        private long[] previous;
        private long previousTimeouts;
        private long previousRanges;
        private final ArrayDeque<Interval> window = new ArrayDeque<>();
        private Interval latest;
        double baselineMicros = Double.NaN;
        int baselineIntervals;
        private long baselineAtMillis = Long.MIN_VALUE;

        /** Adds the interval since the previous call. */
        void advance(PeerReplyRecorder.Counters c, long nowMillis, long windowMillis)
        {
            long[] cur = new long[PeerReplyRecorder.BUCKETS];
            for (int i = 0; i < cur.length; i++)
                cur[i] = c.replies(i);
            long timeouts = c.timeouts();
            long[] delta = new long[cur.length];
            for (int i = 0; i < cur.length; i++)
                delta[i] = previous == null ? cur[i] : Math.max(0, cur[i] - previous[i]);
            long dt = previous == null ? timeouts : Math.max(0, timeouts - previousTimeouts);
            long ranges = c.ranges();
            long dr = previous == null ? ranges : Math.max(0, ranges - previousRanges);
            previous = cur;
            previousTimeouts = timeouts;
            previousRanges = ranges;
            latest = new Interval(nowMillis, delta, dt, dr);
            window.addLast(latest);
            while (!window.isEmpty() && window.peekFirst().atMillis <= nowMillis - windowMillis)
                window.removeFirst();
        }

        /** Forgets the window (peer down), keeps the history and the counter baselines. */
        void clearWindow(PeerReplyRecorder.Counters c)
        {
            window.clear();
            latest = null;
            previous = null;
            if (c != null)
                advanceBaselinesOnly(c);
        }

        private void advanceBaselinesOnly(PeerReplyRecorder.Counters c)
        {
            long[] cur = new long[PeerReplyRecorder.BUCKETS];
            for (int i = 0; i < cur.length; i++)
                cur[i] = c.replies(i);
            previous = cur;
            previousTimeouts = c.timeouts();
            previousRanges = c.ranges();
        }

        /** Whether the newest interval brought new read replies, range replies or timeouts. */
        boolean latestHasAttempts()
        {
            return latest != null && latest.count() + latest.ranges + latest.timeouts > 0;
        }

        /** Read replies, range replies and timeouts in the window. */
        long attempts()
        {
            long n = 0;
            for (Interval i : window)
                n += i.count() + i.ranges + i.timeouts;
            return n;
        }

        long samples()
        {
            long n = 0;
            for (Interval i : window)
                for (long v : i.replies)
                    n += v;
            return n;
        }

        long timeouts()
        {
            long n = 0;
            for (Interval i : window)
                n += i.timeouts;
            return n;
        }

        /** Median over the whole window. */
        double p50()
        {
            return recentP50(Long.MAX_VALUE);
        }

        /**
         * Median of the newest replies: the newest intervals of the window, newest first, until they hold at least
         * {@code minSamples} replies (the whole window if it holds fewer). A peer that turns slow and is then avoided
         * by routing gets only a few slow replies; a median over the whole window would stay at the old fast value
         * until the fast replies age out (seen in PeerReplyRecord3Test: about 120 s late, then unknown).
         */
        double recentP50(long minSamples)
        {
            long[] sum = new long[PeerReplyRecorder.BUCKETS];
            long n = 0;
            for (Iterator<Interval> it = window.descendingIterator(); it.hasNext() && n < minSamples; )
            {
                Interval i = it.next();
                for (int b = 0; b < sum.length; b++)
                {
                    sum[b] += i.replies[b];
                    n += i.replies[b];
                }
            }
            return median(sum);
        }

        /** Feeds the latest interval into the history unless the peer is slow or the interval too thin. */
        void learn(boolean slow, AutonomicConfig.PeerLatencyConfig config)
        {
            if (latest == null || slow)
                return;
            long n = 0;
            for (long v : latest.replies)
                n += v;
            if (n < Math.max(1, config.interval_min_samples))
                return;
            double m = median(latest.replies);
            if (Double.isNaN(baselineMicros) || baselineIntervals < config.baseline_min_intervals)
            {
                // plain mean until established, so the first interval does not dominate the history
                baselineMicros = Double.isNaN(baselineMicros) ? m : (baselineMicros * baselineIntervals + m) / (baselineIntervals + 1);
            }
            else
            {
                double halfLife = Math.max(1, config.baseline_half_life.toMilliseconds());
                double alpha = 1 - Math.pow(0.5, (latest.atMillis - baselineAtMillis) / halfLife);
                baselineMicros += Math.min(1, Math.max(0, alpha)) * (m - baselineMicros);
            }
            baselineAtMillis = latest.atMillis;
            baselineIntervals++;
        }

        double establishedBaseline(AutonomicConfig.PeerLatencyConfig config)
        {
            return baselineIntervals >= config.baseline_min_intervals ? baselineMicros : Double.NaN;
        }
    }

    /** Median of a histogram, from bucket middles; NaN if empty. */
    @VisibleForTesting
    static double median(long[] histogram)
    {
        long n = 0;
        for (long v : histogram)
            n += v;
        if (n == 0)
            return Double.NaN;
        long half = (n + 1) / 2;
        long seen = 0;
        for (int b = 0; b < histogram.length; b++)
        {
            seen += histogram[b];
            if (seen >= half)
                return PeerReplyRecorder.middle(b);
        }
        return PeerReplyRecorder.middle(histogram.length - 1);
    }

    private final PeerReplyRecorder recorder;
    private final Supplier<AutonomicConfig.PeerLatencyConfig> config;
    private final Map<InetAddressAndPort, Track> tracks = new HashMap<>();
    private String published;
    private long publishedAtMillis = Long.MIN_VALUE;

    public PeerLatencySensor()
    {
        this(PeerReplyRecorder.instance(), () -> DatabaseDescriptor.getAutonomicConfig().peer_latency);
    }

    @VisibleForTesting
    PeerLatencySensor(PeerReplyRecorder recorder, Supplier<AutonomicConfig.PeerLatencyConfig> config)
    {
        this.recorder = recorder;
        this.config = config;
    }

    @Override
    public String name()
    {
        return "peer_latency";
    }

    @Override
    public Set<SignalId> signals()
    {
        return SIGNALS;
    }

    @Override
    public long minIntervalMillis()
    {
        return 10_000;
    }

    @Override
    public void start()
    {
        recorder.start();
    }

    @Override
    public void stop()
    {
        recorder.stop();
        tracks.clear();
    }

    @Override
    public void collect(ObservationSink sink, long now)
    {
        AutonomicConfig.PeerLatencyConfig cfg = config.get();
        PeerLatencyRule rule = new PeerLatencyRule(cfg);
        long windowMillis = rule.windowMillis();
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        Map<InetAddressAndPort, EndpointState> gossip = Gossiper.instance.getEndpointStates();
        Directory directory = ClusterMetadata.current().directory;
        long approxNow = approxTime.now();

        Map<InetAddressAndPort, PeerLatencyRule.Input> inputs = new HashMap<>();
        for (Iterator<Map.Entry<InetAddressAndPort, PeerReplyRecorder.Counters>> it = recorder.peers().entrySet().iterator(); it.hasNext(); )
        {
            Map.Entry<InetAddressAndPort, PeerReplyRecorder.Counters> e = it.next();
            InetAddressAndPort peer = e.getKey();
            EndpointState state = gossip.get(peer);
            if (peer.equals(self) || state == null)
            {
                it.remove();
                tracks.remove(peer);
                continue;
            }
            String hostId = PeerSensor.peerId(directory, peer);
            Track t = tracks.get(peer);
            if (t == null || !hostId.equals(t.hostId))
            {
                t = new Track();
                t.hostId = hostId;
                tracks.put(peer, t);
            }
            if (!state.isAlive())
            {
                t.clearWindow(e.getValue());
                continue;
            }
            t.advance(e.getValue(), now, windowMillis);
            inputs.put(peer, input(t, e.getValue(), approxNow, cfg));
        }
        tracks.keySet().retainAll(recorder.peers().keySet());

        Map<InetAddressAndPort, PeerLatencyRule.Verdict> verdicts = rule.judge(inputs);
        Map<String, int[]> opinions = readOpinions(gossip, self, directory, now, windowMillis);
        Map<String, Character> mine = new HashMap<>();
        for (Map.Entry<InetAddressAndPort, PeerLatencyRule.Input> e : inputs.entrySet())
        {
            InetAddressAndPort peer = e.getKey();
            PeerLatencyRule.Verdict v = verdicts.get(peer);
            Track t = tracks.get(peer);
            t.learn(v.state == PeerLatencyRule.State.SLOW, cfg);
            String id = PeerSensor.peerId(directory, peer);
            Subject subject = Subject.peer(id);
            PeerLatencyRule.Input in = e.getValue();
            emit(sink, Signals.PEER_REPLY_SAMPLES, subject, now, in.samples);
            emit(sink, Signals.PEER_REPLY_NEWEST_AGE_MS, subject, now, in.newestAgeMillis);
            emit(sink, Signals.PEER_REPLY_P50_MICROS, subject, now, in.p50Micros);
            emit(sink, Signals.PEER_REPLY_BASELINE_MICROS, subject, now, in.baselineMicros);
            emit(sink, Signals.PEER_READ_TIMEOUTS, subject, now, in.timeouts);
            // only for an interval with new attempts: the detector counts one observation per such interval, so a peer
            // that routing stopped reading cannot reach for_evaluations on the same few replies
            if (t.latestHasAttempts())
                emit(sink, Signals.PEER_READ_ATTEMPTS, subject, now, in.attempts);
            int[] o = opinions.getOrDefault(id, new int[2]);
            emit(sink, Signals.PEER_OPINIONS_SLOW, subject, now, o[0]);
            emit(sink, Signals.PEER_OPINIONS_HEALTHY, subject, now, o[1]);
            Character opinion = opinion(v, in);
            if (opinion != null)
                mine.put(id, opinion);
        }
        if (cfg.publish_opinions)
            publish(mine, now);
    }

    /** A "healthy" opinion needs a reply at most this old. */
    static final long HEALTHY_OPINION_MAX_AGE_MILLIS = 30_000;

    /**
     * The opinion this node gossips: S when slow; H only when healthy on a reply at most 30 s old; else none. An
     * observer that routing has steered away from a peer has no current view of it: in a 3-node run (round 3) node 1's
     * last interval mixed fast replies from before the fault with a few slow ones (median 6.6 ms), it kept saying H for
     * 2 minutes after it stopped reading node 3, and contradicted node 2, which saw node 3 at 37 ms all along.
     */
    @VisibleForTesting
    static Character opinion(PeerLatencyRule.Verdict v, PeerLatencyRule.Input in)
    {
        if (v.state == PeerLatencyRule.State.SLOW)
            return 'S';
        if (v.state == PeerLatencyRule.State.HEALTHY && in.newestAgeMillis <= HEALTHY_OPINION_MAX_AGE_MILLIS)
            return 'H';
        return null;
    }

    @VisibleForTesting
    static PeerLatencyRule.Input input(Track t, PeerReplyRecorder.Counters c, long approxNowNanos, AutonomicConfig.PeerLatencyConfig cfg)
    {
        long newest = c.newestNanos();
        double age = newest == 0 ? Double.NaN : Math.max(0, (approxNowNanos - newest) / 1e6);
        return new PeerLatencyRule.Input(t.recentP50(Math.max(1, cfg.min_samples)), t.samples(), age, t.establishedBaseline(cfg), t.timeouts(), t.attempts());
    }

    /** Counts, per peer host id, the other live nodes whose fresh opinion is S ([0]) or H ([1]). */
    private static Map<String, int[]> readOpinions(Map<InetAddressAndPort, EndpointState> gossip, InetAddressAndPort self,
                                                   Directory directory, long nowMillis, long windowMillis)
    {
        Map<String, int[]> out = new HashMap<>();
        for (Map.Entry<InetAddressAndPort, EndpointState> e : gossip.entrySet())
        {
            if (e.getKey().equals(self) || !e.getValue().isAlive())
                continue;
            VersionedValue value = e.getValue().getApplicationState(OPINIONS_STATE);
            if (value == null)
                continue;
            String publisher = PeerSensor.peerId(directory, e.getKey());
            Opinions parsed = Opinions.parse(value.value);
            if (parsed == null || nowMillis - parsed.atMillis > windowMillis)
                continue;
            for (Map.Entry<String, Character> o : parsed.byPeer.entrySet())
            {
                if (o.getKey().equals(publisher))
                    continue;
                int[] counts = out.computeIfAbsent(o.getKey(), k -> new int[2]);
                counts[o.getValue() == 'S' ? 0 : 1]++;
            }
        }
        return out;
    }

    private void publish(Map<String, Character> mine, long now)
    {
        String body = Opinions.format(mine);
        if (body.equals(published) && now - publishedAtMillis < REPUBLISH_MILLIS)
            return;
        try
        {
            if (!Gossiper.instance.isEnabled() || StorageService.instance.valueFactory == null)
                return;
            String value = OPINIONS_VERSION + ' ' + now + (body.isEmpty() ? "" : ' ' + body);
            Gossiper.instance.addLocalApplicationState(OPINIONS_STATE, StorageService.instance.valueFactory.indexStatus(value));
            published = body;
            publishedAtMillis = now;
        }
        catch (RuntimeException e)
        {
            logger.debug("Could not publish peer opinions", e);
        }
    }

    /** The gossiped form: {@code v1 <publisher millis> <host id>:S|H ...}, slow first, bounded. */
    @VisibleForTesting
    static final class Opinions
    {
        final long atMillis;
        final Map<String, Character> byPeer;

        Opinions(long atMillis, Map<String, Character> byPeer)
        {
            this.atMillis = atMillis;
            this.byPeer = byPeer;
        }

        static String format(Map<String, Character> byPeer)
        {
            List<String> slow = new ArrayList<>();
            List<String> healthy = new ArrayList<>();
            for (Map.Entry<String, Character> e : byPeer.entrySet())
                (e.getValue() == 'S' ? slow : healthy).add(e.getKey() + ':' + e.getValue());
            slow.sort(null);
            healthy.sort(null);
            slow.addAll(healthy);
            StringBuilder sb = new StringBuilder();
            int budget = MAX_OPINION_BYTES - 64; // room for the version and the time
            for (String s : slow)
            {
                if (sb.length() + s.length() + 1 > budget)
                    break;
                if (sb.length() > 0)
                    sb.append(' ');
                sb.append(s);
            }
            return sb.toString();
        }

        /** Null if malformed or of another version. */
        static Opinions parse(String value)
        {
            if (value == null)
                return null;
            String[] parts = value.trim().split(" ");
            if (parts.length < 2 || !OPINIONS_VERSION.equals(parts[0]))
                return null;
            long at;
            try
            {
                at = Long.parseLong(parts[1]);
            }
            catch (NumberFormatException e)
            {
                return null;
            }
            Map<String, Character> m = new HashMap<>();
            for (int i = 2; i < parts.length; i++)
            {
                int colon = parts[i].lastIndexOf(':');
                if (colon <= 0 || colon != parts[i].length() - 2)
                    continue;
                char c = parts[i].charAt(colon + 1);
                if (c == 'S' || c == 'H')
                    m.put(parts[i].substring(0, colon), c);
            }
            return new Opinions(at, m);
        }
    }
}
