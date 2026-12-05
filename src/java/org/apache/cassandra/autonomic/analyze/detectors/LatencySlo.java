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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.function.Function;

import org.apache.cassandra.autonomic.config.AutonomicConfig;
import org.apache.cassandra.autonomic.knowledge.KnowledgeView;
import org.apache.cassandra.autonomic.knowledge.Series;
import org.apache.cassandra.autonomic.model.Diagnosis;
import org.apache.cassandra.autonomic.model.SignalId;
import org.apache.cassandra.autonomic.model.Subject;
import org.apache.cassandra.autonomic.monitor.sensors.Signals;
import org.apache.cassandra.utils.LocalizeString;

/**
 * The latency SLO of each request class (read, write) of each subject: the node (coordinator latency) and each table
 * (local latency). It is the operator's value from {@code autonomic.slo} when one is set, otherwise one learned from
 * the subject's own p99 (premise PRE-10, derived settings; design {@code docs/plan/learned-latency-slo.md}):
 * <ul>
 * <li>Baseline: the median of the subject's p99 samples over the last {@code learning_window}, at most one sample
 * learned per {@code learning_window / 120}, only from sensor intervals where the class had at least
 * {@code safety.guard_min_ops_per_sec} operations a second (ADR-045: a p99 over a handful of operations is noise).</li>
 * <li>Learned SLO: {@code max(learned_floor, baseline * learned_multiplier)}.</li>
 * <li>Cold start: no learned SLO until at least {@link #MIN_POINTS} samples spread over at least
 * {@code min_learning}; until then the class has no SLO and is never in breach.</li>
 * <li>Freeze: nothing is learned for a subject while a {@code latency_slo_breach} (or, for the node,
 * {@code degraded_self}) on it is active, nor from a sample at or above the raise threshold of the current SLO until
 * the p99 is back below the clear threshold (a breach that has not yet persisted for {@code for_evaluations}). After
 * {@code relearn_after} of continuous breach the new level is learned (as ADR-046 does for the cache).</li>
 * <li>Restart: the baselines are written to {@code system_autonomic.local_state} (key {@link #STATE_PREFIX}) at most
 * every {@link #PERSIST_INTERVAL_MILLIS}; a restored baseline younger than {@code history_ttl} is used until the
 * node has learned a fresh one.</li>
 * </ul>
 * Confined to the control thread, like the detectors that read it.
 */
public class LatencySlo
{
    public static final String STATE_PREFIX = "latency_slo/";
    /** Fewest samples a baseline is made of (as the cache reference of ADR-046). */
    static final int MIN_POINTS = 10;
    /** Samples learned per window at most: the p99 describes about 90 s of operations, so closer samples add little. */
    static final int POINTS_PER_WINDOW = 120;
    static final long PERSIST_INTERVAL_MILLIS = 300_000;
    static final String[] OPS = { "read", "write" };

    private static final SignalId[] NODE_P99 = { Signals.CLIENT_READ_LATENCY_P99_MICROS, Signals.CLIENT_WRITE_LATENCY_P99_MICROS };
    private static final SignalId[] NODE_OPS = { Signals.CLIENT_READ_OPS_PER_SEC, Signals.CLIENT_WRITE_OPS_PER_SEC };
    private static final SignalId[] TABLE_P99 = { Signals.TABLE_READ_LATENCY_P99_MICROS, Signals.TABLE_WRITE_LATENCY_P99_MICROS };
    private static final SignalId[] TABLE_OPS = { Signals.TABLE_READ_OPS_PER_SEC, Signals.TABLE_WRITE_OPS_PER_SEC };

    /** Where a class's SLO comes from. */
    public enum Source
    {
        OPERATOR, LEARNED, NONE
    }

    /** Learning parameters; times in milliseconds, latencies in microseconds. */
    public static final class Settings
    {
        /** Operator SLO per op (read, write), NaN when not set. */
        final double[] operatorMicros;
        final double multiplier;
        final double floorMicros;
        final long windowMillis;
        final long minLearningMillis;
        final long relearnAfterMillis;
        final long restoreMaxAgeMillis;
        final double minOpsPerSec;
        final int maxKeys;
        /** Raise and clear thresholds of {@code latency_slo_breach}, as multiples of the SLO. */
        final double raise;
        final double clear;

        public Settings(double operatorReadMicros, double operatorWriteMicros, double multiplier, double floorMicros,
                        long windowMillis, long minLearningMillis, long relearnAfterMillis, long restoreMaxAgeMillis,
                        double minOpsPerSec, int maxKeys, double raise, double clear)
        {
            if (!(multiplier >= 1) || !(floorMicros >= 0) || windowMillis < 1 || minLearningMillis < 0
                || minLearningMillis > windowMillis || relearnAfterMillis < 1 || maxKeys < 1 || !(raise > 0) || !(clear <= raise))
                throw new IllegalArgumentException("invalid learned SLO settings");
            this.operatorMicros = new double[]{ positiveOrNaN(operatorReadMicros), positiveOrNaN(operatorWriteMicros) };
            this.multiplier = multiplier;
            this.floorMicros = floorMicros;
            this.windowMillis = windowMillis;
            this.minLearningMillis = minLearningMillis;
            this.relearnAfterMillis = relearnAfterMillis;
            this.restoreMaxAgeMillis = restoreMaxAgeMillis;
            this.minOpsPerSec = Math.max(0, minOpsPerSec);
            this.maxKeys = maxKeys;
            this.raise = raise;
            this.clear = clear;
        }

        private static double positiveOrNaN(double v)
        {
            return v > 0 ? v : Double.NaN;
        }

        /** From {@code autonomic.slo}, {@code safety.guard_min_ops_per_sec} and the latency detector's thresholds. */
        public static Settings fromConfig(AutonomicConfig config, int maxSubjects, double raise, double clear)
        {
            AutonomicConfig.SloConfig slo = config.slo;
            return new Settings(micros(slo.read_latency_p99), micros(slo.write_latency_p99), slo.learned_multiplier,
                                slo.learned_floor.toMilliseconds() * 1000.0, slo.learning_window.toMilliseconds(),
                                Math.min(slo.min_learning.toMilliseconds(), slo.learning_window.toMilliseconds()),
                                slo.relearn_after.toMilliseconds(), config.history_ttl.toSeconds() * 1000L,
                                config.safety.guard_min_ops_per_sec, 2 * maxSubjects, raise, clear);
        }

        private static double micros(org.apache.cassandra.config.DurationSpec.IntMillisecondsBound d)
        {
            return d == null ? Double.NaN : d.toMilliseconds() * 1000.0;
        }
    }

    private static final class Key
    {
        final Subject subject;
        final int op;

        Key(Subject subject, int op)
        {
            this.subject = subject;
            this.op = op;
        }

        @Override
        public boolean equals(Object o)
        {
            return o instanceof Key && ((Key) o).op == op && ((Key) o).subject.equals(subject);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(subject, op);
        }

        String stateKey()
        {
            return STATE_PREFIX + OPS[op] + '/' + subject.asString();
        }
    }

    /** Learned samples of one class of one subject, oldest first, in a ring. */
    private static final class History
    {
        final long[] times = new long[POINTS_PER_WINDOW + 2];
        final double[] values = new double[POINTS_PER_WINDOW + 2];
        int head;
        int size;
        long lastSeen = Long.MIN_VALUE;
        long lastLearned = Long.MIN_VALUE;
        /** Median of the samples once established, else NaN. */
        double baseline = Double.NaN;
        /** In a run of samples at or above the raise threshold, not yet back below clear. */
        boolean suspect;
        /** Observation time of the first sample of the current suspect run. */
        long suspectSince = Long.MIN_VALUE;
        double restored = Double.NaN;
        /** When the restored baseline was read; a restored class not seen within {@code relearn_after} is forgotten. */
        long restoredAt = Long.MIN_VALUE;
        long persistedAt = Long.MIN_VALUE;
        /** {@link #lastLearned} at the last write: nothing is written again until something new is learned. */
        long persistedLearned = Long.MIN_VALUE;
        /** Id of the table the samples are of (null for the node or when unknown): a recreated table starts over. */
        String tableId;

        long time(int i)
        {
            return times[(head + i) % times.length];
        }

        double value(int i)
        {
            return values[(head + i) % values.length];
        }

        void add(long t, double v)
        {
            if (size == times.length)
            {
                head = (head + 1) % times.length;
                size--;
            }
            int at = (head + size) % times.length;
            times[at] = t;
            values[at] = v;
            size++;
        }

        void trim(long oldest)
        {
            while (size > 0 && time(0) < oldest)
            {
                head = (head + 1) % times.length;
                size--;
            }
        }

        double effectiveBaseline()
        {
            return Double.isNaN(baseline) ? restored : baseline;
        }
    }

    private final Settings settings;
    private final long learnIntervalMillis;
    private final Map<Key, History> histories = new LinkedHashMap<>();
    private long observedAtMillis = Long.MIN_VALUE;
    /** Published for other threads ({@code autonomic_status}); the rest of the state is control-thread confined. */
    private volatile Map<String, String> status = Map.of();

    /** Version of the value written to {@code local_state}. */
    static final String STATE_VERSION = "v1:";

    private final Function<Subject, String> tableIds;

    /** Without table ids: a dropped and recreated table keeps the old table's baseline (tests). */
    public LatencySlo(Settings settings)
    {
        this(settings, subject -> null);
    }

    /** @param tableIds the id of a table subject's current table, or null if unknown */
    public LatencySlo(Settings settings, Function<Subject, String> tableIds)
    {
        this.settings = settings;
        this.tableIds = tableIds;
        this.learnIntervalMillis = settings.windowMillis / POINTS_PER_WINDOW;
    }

    private String tableId(Subject subject)
    {
        if (subject.kind != Subject.Kind.TABLE)
            return null;
        try
        {
            return tableIds.apply(subject);
        }
        catch (RuntimeException e)
        {
            return null;
        }
    }

    public Settings settings()
    {
        return settings;
    }

    private static SignalId[] p99Signals(Subject s)
    {
        return s.kind == Subject.Kind.TABLE ? TABLE_P99 : NODE_P99;
    }

    private static SignalId[] opsSignals(Subject s)
    {
        return s.kind == Subject.Kind.TABLE ? TABLE_OPS : NODE_OPS;
    }

    /** Signals read: the p99 and the operation rate of each class. */
    public static Set<SignalId> inputs()
    {
        Set<SignalId> s = new HashSet<>(Arrays.asList(NODE_P99));
        s.addAll(Arrays.asList(NODE_OPS));
        s.addAll(Arrays.asList(TABLE_P99));
        s.addAll(Arrays.asList(TABLE_OPS));
        return s;
    }

    /**
     * Learns from the samples that arrived since the last call. Idempotent within one evaluation: the detectors that
     * read the SLO each call it, and only the first call of an evaluation does anything.
     */
    public void observe(KnowledgeView knowledge, long lookbackMillis)
    {
        long now = knowledge.nowMillis();
        if (now == observedAtMillis)
            return;
        observedAtMillis = now;
        // per subject with an open latency diagnosis: frozen (FROZEN) or, once open for relearn_after, relearning (RELEARN)
        Map<Subject, Boolean> breached = new HashMap<>();
        for (Diagnosis d : knowledge.activeDiagnoses())
            if (d.type.equals(LatencySloBreachDetector.NAME) || d.type.equals(DegradedSelfDetector.NAME))
                breached.merge(d.subject, now - d.firstSeenMillis >= settings.relearnAfterMillis ? RELEARN : FROZEN, (a, b) -> a && b);
        for (SignalId[] p99 : new SignalId[][]{ NODE_P99, TABLE_P99 })
            for (int op = 0; op < 2; op++)
                for (Subject subject : knowledge.subjects(p99[op]))
                    if (subject.kind == (p99 == NODE_P99 ? Subject.Kind.NODE : Subject.Kind.TABLE))
                        learn(new Key(subject, op), knowledge, lookbackMillis, breached.get(subject));
        // forget classes not seen for longer than relearn_after (a dropped table)
        histories.values().removeIf(h -> h.lastSeen != Long.MIN_VALUE ? now - h.lastSeen > settings.relearnAfterMillis
                                                                      : h.restoredAt != Long.MIN_VALUE && now - h.restoredAt > settings.relearnAfterMillis);
        publishStatus();
    }

    private void publishStatus()
    {
        Map<String, String> out = new LinkedHashMap<>();
        int tables = 0;
        int learned = 0;
        for (Map.Entry<Key, History> e : histories.entrySet())
        {
            if (e.getKey().subject.kind != Subject.Kind.TABLE)
                continue;
            tables++;
            if (!Double.isNaN(e.getValue().effectiveBaseline()))
                learned++;
        }
        for (int op = 0; op < 2; op++)
            out.put("latency_slo." + OPS[op], describe(Subject.node(), op));
        out.put("latency_slo.table_classes", learned + " learned of " + tables);
        status = out;
    }

    /** Status lines for {@code autonomic_status}; safe from any thread. */
    public Map<String, String> status()
    {
        return status;
    }

    private static final Boolean RELEARN = Boolean.TRUE;
    private static final Boolean FROZEN = Boolean.FALSE;

    /** @param breach null if no latency diagnosis is open on the subject, else {@link #FROZEN} or {@link #RELEARN} */
    private void learn(Key key, KnowledgeView knowledge, long lookbackMillis, Boolean breach)
    {
        Series s = knowledge.series(p99Signals(key.subject)[key.op], key.subject, lookbackMillis);
        if (s.isEmpty())
            return;
        History h = histories.get(key);
        String id = tableId(key.subject);
        if (h != null && id != null && h.tableId != null && !id.equals(h.tableId))
        {
            // the table was dropped and recreated under the same name: start over, without re-reading the old
            // table's samples still in the observation store
            long seen = h.lastSeen;
            h = new History();
            h.lastSeen = seen;
            histories.put(key, h);
        }
        if (h == null)
        {
            if (histories.size() >= settings.maxKeys)
                return;
            h = new History();
            histories.put(key, h);
        }
        if (id != null)
            h.tableId = id;
        Series ops = knowledge.series(opsSignals(key.subject)[key.op], key.subject, lookbackMillis);
        for (int i = 0; i < s.size(); i++)
        {
            long t = s.times[i];
            if (t <= h.lastSeen)
                continue;
            h.lastSeen = t;
            double v = s.values[i];
            if (!(rateAt(ops, t) >= settings.minOpsPerSec) || Double.isNaN(v) || v < 0)
                continue;   // no traffic: a p99 over a handful of operations is noise (ADR-045)
            if (breach == FROZEN)
                continue;
            // judged against the SLO in effect: a sample that breaches it is not learned until the breach ends
            double slo = Double.isNaN(settings.operatorMicros[key.op]) ? learnedMicros(h) : settings.operatorMicros[key.op];
            if (breach == RELEARN)
                h.suspect = false;
            else if (!Double.isNaN(slo))
            {
                boolean was = h.suspect;
                h.suspect = was ? v >= settings.clear * slo : v >= settings.raise * slo;
                if (h.suspect && !was)
                    h.suspectSince = t;
                // a suspect run with no diagnosis (it did not persist, then the p99 stayed between clear and raise)
                // is learned after relearn_after, as an open breach is
                if (h.suspect && t - h.suspectSince < settings.relearnAfterMillis)
                    continue;
            }
            if (h.lastLearned != Long.MIN_VALUE && t - h.lastLearned < learnIntervalMillis)
                continue;
            h.add(t, v);
            h.lastLearned = t;
            h.trim(t - settings.windowMillis);
            h.baseline = h.size >= MIN_POINTS && h.time(h.size - 1) - h.time(0) >= settings.minLearningMillis
                         ? median(h) : h.baseline;
        }
    }

    /** The rate of the interval that ends at {@code t}: the point at {@code t}, else the newest one before it. */
    private static double rateAt(Series ops, long t)
    {
        double rate = Double.NaN;
        for (int i = 0; i < ops.size() && ops.times[i] <= t; i++)
            rate = ops.values[i];
        return rate;
    }

    private static double median(History h)
    {
        double[] v = new double[h.size];
        for (int i = 0; i < h.size; i++)
            v[i] = h.value(i);
        Arrays.sort(v);
        int m = v.length / 2;
        return v.length % 2 == 1 ? v[m] : (v[m - 1] + v[m]) / 2;
    }

    private double learnedMicros(History h)
    {
        double b = h == null ? Double.NaN : h.effectiveBaseline();
        return Double.isNaN(b) ? Double.NaN : Math.max(settings.floorMicros, b * settings.multiplier);
    }

    /** {@code 0} read, {@code 1} write. */
    public Source source(Subject subject, int op)
    {
        if (!Double.isNaN(settings.operatorMicros[op]))
            return Source.OPERATOR;
        return Double.isNaN(learnedMicros(histories.get(new Key(subject, op)))) ? Source.NONE : Source.LEARNED;
    }

    /** The SLO in effect: the operator's, else the learned one; empty while neither exists (cold start). */
    public OptionalDouble sloMicros(Subject subject, int op)
    {
        if (!Double.isNaN(settings.operatorMicros[op]))
            return OptionalDouble.of(settings.operatorMicros[op]);
        return learnedSloMicros(subject, op);
    }

    /** The learned SLO, whether or not it is in effect. */
    public OptionalDouble learnedSloMicros(Subject subject, int op)
    {
        double v = learnedMicros(histories.get(new Key(subject, op)));
        return Double.isNaN(v) ? OptionalDouble.empty() : OptionalDouble.of(v);
    }

    /** The learned baseline (median p99), fresh or restored. */
    public OptionalDouble baselineMicros(Subject subject, int op)
    {
        History h = histories.get(new Key(subject, op));
        double b = h == null ? Double.NaN : h.effectiveBaseline();
        return Double.isNaN(b) ? OptionalDouble.empty() : OptionalDouble.of(b);
    }

    /** Samples learned so far for a class (for status while learning). */
    public int samples(Subject subject, int op)
    {
        History h = histories.get(new Key(subject, op));
        return h == null ? 0 : h.size;
    }

    /**
     * True if the class had at least {@code safety.guard_min_ops_per_sec} operations a second in its newest sensor
     * interval. A learned SLO is judged only then: on an idle class the p99 is a decaying maximum (ADR-045).
     */
    public boolean hasTraffic(Subject subject, int op, KnowledgeView knowledge, long maxAgeMillis)
    {
        Series ops = knowledge.series(opsSignals(subject)[op], subject, maxAgeMillis);
        return !ops.isEmpty() && ops.values[ops.size() - 1] >= settings.minOpsPerSec;
    }

    /** Evidence entries for one class: source, SLO, learned SLO and baseline. */
    public void addEvidence(Subject subject, int op, Map<String, String> evidence)
    {
        String p = OPS[op] + "_slo";
        evidence.put(p + "_source", LocalizeString.toLowerCaseLocalized(source(subject, op).name(), Locale.ROOT));
        learnedSloMicros(subject, op).ifPresent(v -> evidence.put(p + "_learned_micros", format(v)));
        baselineMicros(subject, op).ifPresent(v -> evidence.put(p + "_baseline_micros", format(v)));
    }

    /** One line for {@code autonomic_status}. */
    public String describe(Subject subject, int op)
    {
        OptionalDouble learned = learnedSloMicros(subject, op);
        OptionalDouble baseline = baselineMicros(subject, op);
        String l = learned.isPresent()
                   ? String.format(Locale.ROOT, "learned %.1f ms (baseline p99 %.1f ms x %.1f, floor %.1f ms)", learned.getAsDouble() / 1000,
                                   baseline.getAsDouble() / 1000, settings.multiplier, settings.floorMicros / 1000)
                   : "learning (" + samples(subject, op) + " samples, needs " + MIN_POINTS + " over " + settings.minLearningMillis / 1000 + " s)";
        if (!Double.isNaN(settings.operatorMicros[op]))
            return String.format(Locale.ROOT, "operator %.1f ms; %s", settings.operatorMicros[op] / 1000, l);
        return l;
    }

    /**
     * Baselines to write to {@code local_state}: those established, with a sample learned since their last write, and
     * not written for {@link #PERSIST_INTERVAL_MILLIS}. The value is {@code v1:<baseline>@<time of the newest learned
     * sample>@<table id or ->}, so a baseline that stops learning ages out after {@code history_ttl}.
     */
    public Map<String, String> toPersist(long nowMillis)
    {
        Map<String, String> out = new LinkedHashMap<>();
        for (Map.Entry<Key, History> e : histories.entrySet())
        {
            History h = e.getValue();
            if (Double.isNaN(h.baseline) || h.lastLearned <= h.persistedLearned
                || (h.persistedAt != Long.MIN_VALUE && nowMillis - h.persistedAt < PERSIST_INTERVAL_MILLIS))
                continue;
            h.persistedAt = nowMillis;
            h.persistedLearned = h.lastLearned;
            out.put(e.getKey().stateKey(), STATE_VERSION + format(h.baseline) + '@' + h.lastLearned + '@' + (h.tableId == null ? "-" : h.tableId));
        }
        return out;
    }

    /** Restores baselines written by {@link #toPersist}; entries older than {@code history_ttl} or malformed are ignored. */
    public int restore(Map<String, String> state, long nowMillis)
    {
        int restored = 0;
        for (Map.Entry<String, String> e : state.entrySet())
        {
            try
            {
                String rest = e.getKey().substring(STATE_PREFIX.length());
                int slash = rest.indexOf('/');
                int op = Arrays.asList(OPS).indexOf(rest.substring(0, slash));
                Subject subject = Subject.parse(rest.substring(slash + 1));
                if (op < 0 || (subject.kind != Subject.Kind.NODE && subject.kind != Subject.Kind.TABLE))
                    continue;
                if (!e.getValue().startsWith(STATE_VERSION))
                    continue;
                String[] parts = e.getValue().substring(STATE_VERSION.length()).split("@");
                double baseline = Double.parseDouble(parts[0]);
                long learnedAt = Long.parseLong(parts[1]);
                String storedId = "-".equals(parts[2]) ? null : parts[2];
                String currentId = tableId(subject);
                if (!(baseline > 0) || nowMillis - learnedAt > settings.restoreMaxAgeMillis || histories.size() >= settings.maxKeys
                    || (storedId != null && currentId != null && !storedId.equals(currentId)))
                    continue;
                History h = histories.computeIfAbsent(new Key(subject, op), k -> new History());
                h.restored = baseline;
                h.restoredAt = nowMillis;
                h.tableId = storedId;
                h.persistedLearned = learnedAt;
                restored++;
            }
            catch (RuntimeException ex)
            {
                // malformed entry: ignored
            }
        }
        return restored;
    }

    private static String format(double v)
    {
        return v == Math.rint(v) && Math.abs(v) < 1e15 ? Long.toString((long) v) : String.format(Locale.ROOT, "%.4g", v);
    }
}
