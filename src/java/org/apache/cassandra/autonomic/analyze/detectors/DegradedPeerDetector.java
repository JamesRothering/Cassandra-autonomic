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

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.function.LongSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.autonomic.config.AutonomicConfig;
import org.apache.cassandra.autonomic.knowledge.KnowledgeView;
import org.apache.cassandra.autonomic.knowledge.Series;
import org.apache.cassandra.autonomic.model.Severity;
import org.apache.cassandra.autonomic.model.SignalId;
import org.apache.cassandra.autonomic.model.Subject;
import org.apache.cassandra.autonomic.monitor.sensors.PeerLatencyRule;
import org.apache.cassandra.autonomic.monitor.sensors.Signals;
import org.apache.cassandra.config.DatabaseDescriptor;

/**
 * A slow peer (FM-CLU-02), judged on the layer's own reply record by {@link PeerLatencyRule}: well above its own
 * history and above the other known peers, or timing out. Works from one other known peer up, so on 3 nodes too
 * (G-3). Unknown peers (too few or too old replies, no history) are never flagged. The measure is the rule's
 * slowness, 1.0 at the thresholds.
 * <p>
 * Confirmation by the other nodes' gossiped opinions: <b>confirmed</b> (at least one other node says slow, and no
 * more say healthy) is WARN, CRITICAL at twice the threshold; <b>unconfirmed</b> (no other node has an opinion) is
 * INFO; <b>contradicted</b> (only "healthy" opinions) is not raised: the slowness is seen from this node only, a path
 * or this node (FM-NET-04, FM-CLU-03), logged at debug.
 * <p>
 * Hold: once open, a peer that becomes unknown keeps its last measurement for the snitch reset interval plus the
 * window, because the dynamic snitch sends no reads to the peer it ranks worst until its reset, so no sample can
 * arrive. The snitch score is evidence of that routing only. Subject is the peer.
 */
public class DegradedPeerDetector extends PeerDetector
{
    private static final Logger logger = LoggerFactory.getLogger(DegradedPeerDetector.class);

    public static final String NAME = "degraded_peer";
    /** Raise threshold on the rule's slowness; default 1.0 (the {@code peer_latency} thresholds). */
    public static final String SLOWNESS_KEY = "slowness";

    enum Confirmation
    {
        CONFIRMED("confirmed"), UNCONFIRMED("unconfirmed"), CONTRADICTED("contradicted");

        final String label;

        Confirmation(String label)
        {
            this.label = label;
        }
    }

    private static final class Held
    {
        final double value;
        final long observedAtMillis;
        final long sinceMillis;
        final Confirmation confirmation;

        Held(double value, long observedAtMillis, long sinceMillis, Confirmation confirmation)
        {
            this.value = value;
            this.observedAtMillis = observedAtMillis;
            this.sinceMillis = sinceMillis;
            this.confirmation = confirmation;
        }
    }

    private final PeerLatencyRule rule;
    private final LongSupplier holdMillis;
    private Map<Subject, PeerLatencyRule.Input> inputs = Collections.emptyMap();
    private Map<Subject, PeerLatencyRule.Verdict> verdicts = Collections.emptyMap();
    private final Map<Subject, Held> held = new HashMap<>();
    private final Map<Subject, Confirmation> confirmation = new HashMap<>();
    private final Map<Subject, Boolean> holding = new HashMap<>();

    public DegradedPeerDetector(Settings settings, PeerLatencyRule rule, LongSupplier holdMillis)
    {
        super(NAME, Signals.PEER_REPLY_P50_MICROS, settings, 1);
        this.rule = rule;
        this.holdMillis = holdMillis;
    }

    public static DegradedPeerDetector fromConfig(Map<String, Object> options, AutonomicConfig.PeerLatencyConfig peerLatency)
    {
        warnRetired(NAME, options);
        PeerLatencyRule rule = new PeerLatencyRule(peerLatency);
        return new DegradedPeerDetector(Settings.fromConfig(options, SLOWNESS_KEY, 1.0), rule, () -> snitchResetMillis() + rule.windowMillis());
    }

    /** {@code dynamic_snitch_reset_interval}, or its default of 10 minutes when the configuration is not loaded. */
    static long snitchResetMillis()
    {
        try
        {
            return DatabaseDescriptor.getDynamicResetInterval();
        }
        catch (RuntimeException e)
        {
            return 600_000;
        }
    }

    @Override
    public Set<SignalId> requires()
    {
        return Set.of(Signals.PEER_REPLY_P50_MICROS, Signals.PEER_REPLY_SAMPLES, Signals.PEER_REPLY_NEWEST_AGE_MS,
                      Signals.PEER_REPLY_BASELINE_MICROS, Signals.PEER_READ_TIMEOUTS, Signals.PEER_READ_ATTEMPTS, Signals.PEER_OPINIONS_SLOW,
                      Signals.PEER_OPINIONS_HEALTHY, Signals.PEER_ALIVE, Signals.PEER_SNITCH_SCORE);
    }

    @Override
    protected void beginEvaluation(KnowledgeView knowledge)
    {
        inputs = replyInputs(knowledge);
        verdicts = rule.judge(inputs);
        held.keySet().retainAll(inputs.keySet());
        confirmation.clear();
        holding.clear();
    }

    @Override
    protected Collection<Subject> subjects(KnowledgeView knowledge)
    {
        return inputs.keySet();
    }

    private Confirmation confirmation(Subject subject, KnowledgeView knowledge)
    {
        double agree = newest(Signals.PEER_OPINIONS_SLOW, subject, knowledge);
        double disagree = newest(Signals.PEER_OPINIONS_HEALTHY, subject, knowledge);
        agree = Double.isNaN(agree) ? 0 : agree;
        disagree = Double.isNaN(disagree) ? 0 : disagree;
        if (agree >= 1 && agree >= disagree)
            return Confirmation.CONFIRMED;
        return disagree >= 1 ? Confirmation.CONTRADICTED : Confirmation.UNCONFIRMED;
    }

    private double newest(SignalId signal, Subject subject, KnowledgeView knowledge)
    {
        Series s = knowledge.series(signal, subject, settings().maxSignalAgeMillis);
        return s.isEmpty() ? Double.NaN : s.values[s.size() - 1];
    }

    @Override
    protected OptionalDouble measure(Subject subject, KnowledgeView knowledge)
    {
        PeerLatencyRule.Verdict v = verdicts.get(subject);
        long now = knowledge.nowMillis();
        if (v == null || v.state == PeerLatencyRule.State.UNKNOWN)
        {
            Held h = held.get(subject);
            if (h == null || now - h.sinceMillis > holdMillis.getAsLong())
            {
                held.remove(subject);
                return OptionalDouble.empty();
            }
            observedAt(h.observedAtMillis);
            holding.put(subject, true);
            // a confirmed diagnosis keeps its severity while held: the other nodes avoid the peer too and stop opining
            Confirmation current = confirmation(subject, knowledge);
            confirmation.put(subject, h.confirmation == Confirmation.CONFIRMED ? Confirmation.CONFIRMED : current);
            return OptionalDouble.of(h.value);
        }
        // one observation per 10 s interval with new attempts (the sensor emits read_attempts only then)
        Series s = knowledge.series(Signals.PEER_READ_ATTEMPTS, subject, settings().maxSignalAgeMillis);
        if (s.isEmpty())
            return OptionalDouble.empty();
        long at = s.times[s.size() - 1];
        observedAt(at);
        Confirmation c = confirmation(subject, knowledge);
        confirmation.put(subject, c);
        if (v.state == PeerLatencyRule.State.SLOW && c == Confirmation.CONTRADICTED)
        {
            logger.debug("Peer {} is slow from this node only (slowness {}, own {}, vs peers {}); other nodes see it healthy: "
                         + "a path or this node, not the peer", subject.detail, v.slowness, v.ownRatio, v.peerRatio);
            held.remove(subject);
            return OptionalDouble.empty();
        }
        Held previous = held.get(subject);
        Confirmation kept = v.state == PeerLatencyRule.State.SLOW && previous != null && previous.confirmation == Confirmation.CONFIRMED
                            ? Confirmation.CONFIRMED : c;
        held.put(subject, new Held(v.slowness, at, now, kept));
        return OptionalDouble.of(v.slowness);
    }

    @Override
    protected Severity severity(Subject subject, double value, KnowledgeView knowledge)
    {
        if (confirmation.get(subject) != Confirmation.CONFIRMED)
            return Severity.INFO;
        return value >= 2 * settings().raise ? Severity.CRITICAL : Severity.WARN;
    }

    @Override
    protected double confidence(Subject subject, double value)
    {
        return confirmation.get(subject) == Confirmation.CONFIRMED ? 0.9 : 0.5;
    }

    @Override
    protected String summary(Subject subject, double value)
    {
        Confirmation c = confirmation.get(subject);
        return String.format("Peer %s replies to reads slowly (%.1fx the slow-peer thresholds)%s", subject.detail, value,
                             c == Confirmation.CONFIRMED ? ", confirmed by another node" : ", not confirmed by another node");
    }

    @Override
    protected void addEvidence(Subject subject, double value, Map<String, String> evidence, KnowledgeView knowledge)
    {
        evidence.put("slowness", format(value) + " (raise " + format(settings().raise) + ", clear " + format(settings().clear) + ')');
        Confirmation c = confirmation.get(subject);
        evidence.put("confirmation", (c == null ? Confirmation.UNCONFIRMED : c).label);
        PeerLatencyRule.Verdict v = verdicts.get(subject);
        if (v != null && v.state != PeerLatencyRule.State.UNKNOWN)
        {
            evidence.put("own_ratio", format(v.ownRatio) + " (threshold " + format(rule.config().own_ratio) + ')');
            evidence.put("peer_ratio", format(v.peerRatio) + " (threshold " + format(rule.config().peer_ratio) + ')');
            evidence.put("excess_micros", format(v.excessMicros));
            evidence.put("other_peers_p50_micros", format(v.othersMedianMicros));
        }
        if (Boolean.TRUE.equals(holding.get(subject)))
        {
            Held h = held.get(subject);
            evidence.put("held", "no fresh replies since " + (h == null ? "?" : Long.toString(h.observedAtMillis))
                                 + "; the dynamic snitch sends no reads to the peer it ranks worst until its reset");
        }
        PeerLatencyRule.Input in = inputs.get(subject);
        if (in != null)
        {
            evidence.put(Signals.PEER_REPLY_P50_MICROS.name, format(in.p50Micros));
            evidence.put(Signals.PEER_REPLY_BASELINE_MICROS.name, format(in.baselineMicros));
            evidence.put(Signals.PEER_REPLY_SAMPLES.name, format(in.samples));
            evidence.put(Signals.PEER_REPLY_NEWEST_AGE_MS.name, format(in.newestAgeMillis));
            evidence.put(Signals.PEER_READ_TIMEOUTS.name, format(in.timeouts));
        }
        evidence.put(Signals.PEER_OPINIONS_SLOW.name, format(orZero(newest(Signals.PEER_OPINIONS_SLOW, subject, knowledge))));
        evidence.put(Signals.PEER_OPINIONS_HEALTHY.name, format(orZero(newest(Signals.PEER_OPINIONS_HEALTHY, subject, knowledge))));
        double score = newest(Signals.PEER_SNITCH_SCORE, subject, knowledge);
        if (!Double.isNaN(score))
            evidence.put(Signals.PEER_SNITCH_SCORE.name, format(score) + " (routing only)");
        evidence.put("peer", String.valueOf(subject.detail));
    }

    private static double orZero(double v)
    {
        return Double.isNaN(v) ? 0 : v;
    }
}
