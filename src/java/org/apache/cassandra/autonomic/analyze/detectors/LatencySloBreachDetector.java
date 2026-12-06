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
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Set;

import org.apache.cassandra.autonomic.analyze.ThresholdDetector;
import org.apache.cassandra.autonomic.knowledge.KnowledgeView;
import org.apache.cassandra.autonomic.model.Severity;
import org.apache.cassandra.autonomic.model.SignalId;
import org.apache.cassandra.autonomic.model.Subject;
import org.apache.cassandra.autonomic.monitor.sensors.Signals;

/**
 * p99 read or write latency above its SLO, per table (local table latency) and for the node (coordinator latency).
 * The SLO is the operator's ({@code autonomic.slo.read_latency_p99} / {@code write_latency_p99}) when set, else the
 * one learned from the subject's own baseline ({@link LatencySlo}; until it is learned the class has no SLO and is
 * never in breach). A learned SLO is judged only while the class has traffic ({@code safety.guard_min_ops_per_sec},
 * ADR-045). The measurement is the worse of read and write p99 as a multiple of its SLO, so the raise threshold
 * {@code slo_multiple} (default 1.0) and the clear threshold (default 0.8, option {@code clear_threshold}) are
 * multiples of the SLO. Failure-mode rows FM-CLI-01, FM-CLU-03 (cause), FM-WRT-01 (cause).
 */
public class LatencySloBreachDetector extends ThresholdDetector
{
    public static final String NAME = "latency_slo_breach";
    public static final String MULTIPLE_KEY = "slo_multiple";
    private static final double CRITICAL_MULTIPLE = 2.0;

    private static final SignalId[] TABLE_SIGNALS = { Signals.TABLE_READ_LATENCY_P99_MICROS, Signals.TABLE_WRITE_LATENCY_P99_MICROS };
    private static final SignalId[] NODE_SIGNALS = { Signals.CLIENT_READ_LATENCY_P99_MICROS, Signals.CLIENT_WRITE_LATENCY_P99_MICROS };

    private final LatencySlo slo;

    public LatencySloBreachDetector(Settings settings, LatencySlo slo)
    {
        super(NAME, NAME, Signals.TABLE_READ_LATENCY_P99_MICROS, settings);
        this.slo = slo;
    }

    /** Settings of the detector, which the learned SLO also needs (its freeze thresholds). */
    public static Settings settings(Map<String, Object> options)
    {
        return Settings.fromConfig(options, MULTIPLE_KEY, 1.0);
    }

    public static LatencySloBreachDetector fromConfig(Map<String, Object> options, LatencySlo slo)
    {
        return new LatencySloBreachDetector(settings(options), slo);
    }

    public LatencySlo slo()
    {
        return slo;
    }

    @Override
    public Set<SignalId> requires()
    {
        Set<SignalId> s = new LinkedHashSet<>(Set.of(TABLE_SIGNALS));
        s.addAll(Set.of(NODE_SIGNALS));
        s.addAll(LatencySlo.inputs());
        return s;
    }

    @Override
    protected void beginEvaluation(KnowledgeView knowledge)
    {
        slo.observe(knowledge, settings().maxSignalAgeMillis);
    }

    @Override
    protected Collection<Subject> subjects(KnowledgeView knowledge)
    {
        Set<Subject> all = new LinkedHashSet<>();
        for (SignalId id : TABLE_SIGNALS)
            all.addAll(knowledge.subjects(id));
        for (SignalId id : NODE_SIGNALS)
            all.addAll(knowledge.subjects(id));
        return all;
    }

    private static SignalId[] signals(Subject subject)
    {
        return subject.kind == Subject.Kind.TABLE ? TABLE_SIGNALS : NODE_SIGNALS;
    }

    /** The SLO of one class if it is to be judged now: set, and (if learned) the class has traffic. */
    static OptionalDouble judgedSlo(LatencySlo slo, Subject subject, int op, KnowledgeView knowledge, long maxAgeMillis)
    {
        OptionalDouble s = slo.sloMicros(subject, op);
        if (!s.isPresent() || !(s.getAsDouble() > 0))
            return OptionalDouble.empty();
        if (slo.source(subject, op) == LatencySlo.Source.LEARNED && !slo.hasTraffic(subject, op, knowledge, maxAgeMillis))
            return OptionalDouble.empty();
        return s;
    }

    private static final String[] OPS = { "read", "write" };

    /**
     * {@code "<p99> us (<label><slo> us)"} for a class judged against its SLO, else {@code "<p99> us (<label>unjudged)"}
     * (no SLO yet, or a learned one without traffic). The policies parse it (YieldBackgroundPolicy, DegradedSelfPolicy)
     * to pick the worse class; an unjudged class parses as ratio 0, so its stale p99 is never chosen.
     */
    static String latencyEvidence(double p99, String label, OptionalDouble judged)
    {
        return format(p99) + " us (" + label + (judged.isPresent() ? format(judged.getAsDouble()) + " us" : "unjudged") + ')';
    }

    @Override
    protected OptionalDouble measure(Subject subject, KnowledgeView knowledge)
    {
        if (subject.kind != Subject.Kind.TABLE && subject.kind != Subject.Kind.NODE)
            return OptionalDouble.empty();
        double worst = Double.NaN;
        SignalId[] ids = signals(subject);
        for (int op = 0; op < 2; op++)
        {
            OptionalDouble limit = judgedSlo(slo, subject, op, knowledge, settings().maxSignalAgeMillis);
            if (!limit.isPresent())
                continue;
            OptionalDouble v = latestWithin(ids[op], subject, knowledge);
            if (v.isPresent())
            {
                double ratio = v.getAsDouble() / limit.getAsDouble();
                worst = Double.isNaN(worst) ? ratio : Math.max(worst, ratio);
            }
        }
        return Double.isNaN(worst) ? OptionalDouble.empty() : OptionalDouble.of(worst);
    }

    @Override
    protected Severity severity(Subject subject, double value, KnowledgeView knowledge)
    {
        return value >= CRITICAL_MULTIPLE ? Severity.CRITICAL : Severity.WARN;
    }

    @Override
    protected String summary(Subject subject, double value)
    {
        String where = subject.kind == Subject.Kind.TABLE ? "table " + subject.keyspace + '.' + subject.table : "this node";
        return String.format("p99 latency on %s is %.1fx its SLO", where, value);
    }

    @Override
    protected void addEvidence(Subject subject, double value, Map<String, String> evidence, KnowledgeView knowledge)
    {
        evidence.put("slo_multiple", format(value) + " (raise " + format(settings().raise) + ", clear " + format(settings().clear) + ')');
        SignalId[] ids = signals(subject);
        for (int op = 0; op < 2; op++)
        {
            OptionalDouble v = latestWithin(ids[op], subject, knowledge);
            if (v.isPresent())
                evidence.put(ids[op].name, latencyEvidence(v.getAsDouble(), OPS[op] + " slo ", judgedSlo(slo, subject, op, knowledge, settings().maxSignalAgeMillis)));
            slo.addEvidence(subject, op, evidence);
        }
    }
}
