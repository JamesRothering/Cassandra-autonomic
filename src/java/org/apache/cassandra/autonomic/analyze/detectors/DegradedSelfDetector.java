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
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Set;

import org.apache.cassandra.autonomic.config.AutonomicConfig;
import org.apache.cassandra.autonomic.knowledge.KnowledgeView;
import org.apache.cassandra.autonomic.model.Severity;
import org.apache.cassandra.autonomic.model.SignalId;
import org.apache.cassandra.autonomic.model.Subject;
import org.apache.cassandra.autonomic.monitor.sensors.PeerLatencyRule;
import org.apache.cassandra.autonomic.monitor.sensors.Signals;

/**
 * This node's own coordinator p99 latency (worse of read and write) as a multiple of its SLO ({@link LatencySlo}:
 * the operator's, else the learned one; none, and so no diagnosis, during cold start), at least
 * {@code slo_multiple} (default 1.0), when the peers do not explain it (FM-CLU-03): while any live peer is slow by
 * {@link PeerLatencyRule} on the layer's own reply record, and not contradicted by every other node's opinion, a slow
 * replica is the likelier cause, the measurement is withheld and the node is not blamed; but when every known peer is
 * slow, this node is the common factor and is judged. With no peer known to the record (too few or too old replies)
 * the node cannot be compared and nothing is reported. Before decision 11 this used dynamic snitch scores, which stay stuck on a peer
 * the snitch avoids. Subject is the node.
 */
public class DegradedSelfDetector extends PeerDetector
{
    public static final String NAME = "degraded_self";
    public static final String MULTIPLE_KEY = "slo_multiple";

    private static final SignalId[] LATENCY = { Signals.CLIENT_READ_LATENCY_P99_MICROS, Signals.CLIENT_WRITE_LATENCY_P99_MICROS };

    private final LatencySlo slo;
    private final PeerLatencyRule rule;
    private int peersKnown;
    private int peersSlow;
    private int peersExplaining;

    public DegradedSelfDetector(Settings settings, LatencySlo slo, PeerLatencyRule rule)
    {
        super(NAME, Signals.CLIENT_READ_LATENCY_P99_MICROS, settings, 1);
        this.slo = slo;
        this.rule = rule;
    }

    public static DegradedSelfDetector fromConfig(Map<String, Object> options, LatencySlo slo, AutonomicConfig.PeerLatencyConfig peerLatency)
    {
        warnRetired(NAME, options);
        return new DegradedSelfDetector(Settings.fromConfig(options, MULTIPLE_KEY, 1.0), slo, new PeerLatencyRule(peerLatency));
    }

    public LatencySlo slo()
    {
        return slo;
    }

    @Override
    public Set<SignalId> requires()
    {
        Set<SignalId> s = new java.util.LinkedHashSet<>(Set.of(LATENCY[0], LATENCY[1], Signals.PEER_REPLY_P50_MICROS, Signals.PEER_REPLY_SAMPLES, Signals.PEER_REPLY_NEWEST_AGE_MS,
                      Signals.PEER_REPLY_BASELINE_MICROS, Signals.PEER_READ_TIMEOUTS, Signals.PEER_READ_ATTEMPTS, Signals.PEER_ALIVE,
                      Signals.PEER_OPINIONS_SLOW, Signals.PEER_OPINIONS_HEALTHY));
        s.addAll(LatencySlo.inputs());
        return s;
    }

    @Override
    protected void beginEvaluation(KnowledgeView knowledge)
    {
        slo.observe(knowledge, settings().maxSignalAgeMillis);
        Map<Subject, PeerLatencyRule.Input> inputs = replyInputs(knowledge);
        peersKnown = 0;
        peersSlow = 0;
        peersExplaining = 0;
        for (Map.Entry<Subject, PeerLatencyRule.Verdict> e : rule.judge(inputs).entrySet())
        {
            PeerLatencyRule.Verdict v = e.getValue();
            if (v.state != PeerLatencyRule.State.UNKNOWN)
                peersKnown++;
            if (v.state != PeerLatencyRule.State.SLOW)
                continue;
            peersSlow++;
            // a slow verdict the other nodes contradict is this node's path, not the peer: it explains nothing
            double agree = latestWithin(Signals.PEER_OPINIONS_SLOW, e.getKey(), knowledge).orElse(0);
            double disagree = latestWithin(Signals.PEER_OPINIONS_HEALTHY, e.getKey(), knowledge).orElse(0);
            if (!(agree == 0 && disagree >= 1))
                peersExplaining++;
        }
        // every known peer slow means this node is the common factor (FM-CLU-03), not a peer
        if (peersExplaining > 0 && peersSlow >= peersKnown)
            peersExplaining = 0;
    }

    @Override
    protected Collection<Subject> subjects(KnowledgeView knowledge)
    {
        return Collections.singleton(Subject.node());
    }

    @Override
    protected OptionalDouble measure(Subject subject, KnowledgeView knowledge)
    {
        if (peersKnown < minPeers || peersExplaining > 0)
            return OptionalDouble.empty();
        double worst = Double.NaN;
        for (int op = 0; op < 2; op++)
        {
            OptionalDouble limit = LatencySloBreachDetector.judgedSlo(slo, subject, op, knowledge, settings().maxSignalAgeMillis);
            if (!limit.isPresent())
                continue;
            OptionalDouble v = latestWithin(LATENCY[op], subject, knowledge);
            if (v.isPresent())
                worst = Double.isNaN(worst) ? v.getAsDouble() / limit.getAsDouble() : Math.max(worst, v.getAsDouble() / limit.getAsDouble());
        }
        return Double.isNaN(worst) ? OptionalDouble.empty() : OptionalDouble.of(worst);
    }

    @Override
    protected Severity severity(Subject subject, double value, KnowledgeView knowledge)
    {
        return value >= 2 * settings().raise ? Severity.CRITICAL : Severity.WARN;
    }

    @Override
    protected String summary(Subject subject, double value)
    {
        return String.format("This node's p99 latency is %.1fx its SLO while its peers look healthy", value);
    }

    @Override
    protected void addEvidence(Subject subject, double value, Map<String, String> evidence, KnowledgeView knowledge)
    {
        evidence.put("slo_multiple", format(value) + " (raise " + format(settings().raise) + ", clear " + format(settings().clear) + ')');
        for (int op = 0; op < 2; op++)
        {
            int o = op;
            OptionalDouble limit = LatencySloBreachDetector.judgedSlo(slo, subject, op, knowledge, settings().maxSignalAgeMillis);
            latestWithin(LATENCY[op], subject, knowledge)
                .ifPresent(v -> evidence.put(LATENCY[o].name, LatencySloBreachDetector.latencyEvidence(v, "slo ", limit)));
            slo.addEvidence(subject, op, evidence);
        }
        evidence.put("peers_known", Integer.toString(peersKnown));
        evidence.put("peers_slow", Integer.toString(peersSlow));
        evidence.put("peers_explaining", Integer.toString(peersExplaining));
    }
}
