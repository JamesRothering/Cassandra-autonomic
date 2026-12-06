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

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.autonomic.analyze.ThresholdDetector;
import org.apache.cassandra.autonomic.config.AutonomicConfig;
import org.apache.cassandra.autonomic.knowledge.InMemoryKnowledgeView;
import org.apache.cassandra.autonomic.knowledge.ObservationStore;
import org.apache.cassandra.autonomic.model.Diagnosis;
import org.apache.cassandra.autonomic.model.Observation;
import org.apache.cassandra.autonomic.model.Severity;
import org.apache.cassandra.autonomic.model.SignalId;
import org.apache.cassandra.autonomic.model.Subject;
import org.apache.cassandra.autonomic.monitor.sensors.Signals;
import org.apache.cassandra.config.DurationSpec;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** The learned latency SLO (G-4, docs/plan/learned-latency-slo.md) and its use by {@code latency_slo_breach}. */
public class LatencySloTest
{
    private static final long SENSOR = 5_000;
    private static final Subject NODE = Subject.node();
    private static final Subject T = Subject.table("ks", "t");

    private ObservationStore store;
    private long now;
    private InMemoryKnowledgeView view;

    /** Operator SLO of 50 ms read and 20 ms write, as the old defaults. */
    static LatencySlo operatorSlo()
    {
        AutonomicConfig c = new AutonomicConfig();
        c.slo.read_latency_p99 = new DurationSpec.IntMillisecondsBound("50ms");
        c.slo.write_latency_p99 = new DurationSpec.IntMillisecondsBound("20ms");
        return new LatencySlo(LatencySlo.Settings.fromConfig(c, 1000, 1.0, 0.8));
    }

    /** Shipped multiplier (3), floor (5 ms) and traffic floor (10 ops/s); a 120 s window learned after 60 s. */
    private static AutonomicConfig learning()
    {
        AutonomicConfig c = new AutonomicConfig();
        c.slo.learning_window = new DurationSpec.IntMillisecondsBound("120s");
        c.slo.min_learning = new DurationSpec.IntMillisecondsBound("60s");
        c.slo.relearn_after = new DurationSpec.IntMillisecondsBound("10m");
        return c;
    }

    private LatencySloBreachDetector detector(AutonomicConfig c, int forEvaluations)
    {
        ThresholdDetector.Settings s = LatencySloBreachDetector.settings(Map.of("for_evaluations", forEvaluations));
        return new LatencySloBreachDetector(s, new LatencySlo(LatencySlo.Settings.fromConfig(c, s.maxSubjects, s.raise, s.clear)));
    }

    @Before
    public void setUp()
    {
        store = new ObservationStore(64, 1000);
        now = 1_000_000;
        view = new InMemoryKnowledgeView(store, () -> now);
    }

    private void put(SignalId signal, Subject subject, double value)
    {
        store.accept(new Observation(signal, subject, now, value));
    }

    /** One sensor interval of node reads, then one evaluation. */
    private List<Diagnosis> tick(LatencySloBreachDetector d, double readP99, double readOps)
    {
        now += SENSOR;
        put(Signals.CLIENT_READ_LATENCY_P99_MICROS, NODE, readP99);
        put(Signals.CLIENT_READ_OPS_PER_SEC, NODE, readOps);
        List<Diagnosis> out = d.analyze(view);
        view.setActiveDiagnoses(out);
        return out;
    }

    private List<Diagnosis> ticks(LatencySloBreachDetector d, int n, double readP99, double readOps)
    {
        List<Diagnosis> out = Collections.emptyList();
        for (int i = 0; i < n; i++)
            out = tick(d, readP99, readOps);
        return out;
    }

    @Test
    public void coldStartHasNoSloAndNeverBreaches()
    {
        LatencySloBreachDetector d = detector(learning(), 1);
        // 55 s of samples, 200 ms p99 with traffic: not yet a baseline, so no SLO and no breach
        assertTrue(ticks(d, 11, 200_000, 100).isEmpty());
        assertEquals(LatencySlo.Source.NONE, d.slo().source(NODE, 0));
        assertFalse(d.slo().sloMicros(NODE, 0).isPresent());
        assertTrue(d.slo().status().get("latency_slo.read").startsWith("learning (11 samples"));
    }

    @Test
    public void learnsTheMedianTimesTheMultiplierAndBreachesAboveIt()
    {
        LatencySloBreachDetector d = detector(learning(), 2);
        for (int i = 0; i < 13; i++)
            assertTrue(tick(d, i % 3 == 0 ? 3_000 : 2_000, 100).isEmpty()); // 60 s, median 2 ms
        assertEquals(LatencySlo.Source.LEARNED, d.slo().source(NODE, 0));
        assertEquals(2_000, d.slo().baselineMicros(NODE, 0).getAsDouble(), 0);
        assertEquals(6_000, d.slo().sloMicros(NODE, 0).getAsDouble(), 0);
        assertTrue(tick(d, 5_500, 100).isEmpty());       // below the learned SLO
        assertTrue(tick(d, 20_000, 100).isEmpty());      // first breaching evaluation
        List<Diagnosis> out = tick(d, 20_000, 100);
        assertEquals(1, out.size());
        Diagnosis x = out.get(0);
        assertEquals(NODE, x.subject);
        assertEquals(Severity.CRITICAL, x.severity);     // 3.3x the SLO
        assertEquals("learned", x.evidence.get("read_slo_source"));
        assertEquals("2000", x.evidence.get("read_slo_baseline_micros"));
        assertEquals("6000", x.evidence.get("read_slo_learned_micros"));
        assertTrue(x.evidence.get("client.read_latency_p99_micros").contains("read slo 6000 us"));
        // a class with nothing learned (writes) has no SLO and is not judged
        assertEquals("none", x.evidence.get("write_slo_source"));
    }

    @Test
    public void floorBoundsALowBaseline()
    {
        LatencySloBreachDetector d = detector(learning(), 1);
        ticks(d, 13, 400, 100);                                  // 0.4 ms x 3 = 1.2 ms, below the 5 ms floor
        assertEquals(400, d.slo().baselineMicros(NODE, 0).getAsDouble(), 0);
        assertEquals(5_000, d.slo().sloMicros(NODE, 0).getAsDouble(), 0);
        assertTrue(tick(d, 4_000, 100).isEmpty());               // 10x the baseline, under the floor
        assertEquals(1, tick(d, 6_000, 100).size());
    }

    @Test
    public void learningIsFrozenWhileABreachIsOpenAndForAPendingBreach()
    {
        LatencySloBreachDetector d = detector(learning(), 4);
        ticks(d, 13, 2_000, 100);
        // a pending breach (3 of 4 evaluations) is not learned
        assertTrue(ticks(d, 3, 50_000, 100).isEmpty());
        assertEquals(2_000, d.slo().baselineMicros(NODE, 0).getAsDouble(), 0);
        assertEquals(1, tick(d, 50_000, 100).size());
        // while it is open, even samples below clear are not learned: 30 samples at 1 ms would move the median
        Diagnosis open = view.activeDiagnoses().iterator().next();
        for (int i = 0; i < 30; i++)
        {
            now += SENSOR;
            put(Signals.CLIENT_READ_LATENCY_P99_MICROS, NODE, 1_000);
            put(Signals.CLIENT_READ_OPS_PER_SEC, NODE, 100);
            d.slo().observe(view, 120_000);
            view.setActiveDiagnoses(List.of(open));             // held open, as by another evaluation
        }
        assertEquals(2_000, d.slo().baselineMicros(NODE, 0).getAsDouble(), 0);
        // once it has closed, they are
        view.setActiveDiagnoses(Collections.emptyList());
        ticks(d, 30, 1_000, 100);
        assertEquals(1_000, d.slo().baselineMicros(NODE, 0).getAsDouble(), 0);
    }

    @Test
    public void aBreachLongerThanRelearnAfterIsLearned()
    {
        LatencySloBreachDetector d = detector(learning(), 1);
        ticks(d, 13, 2_000, 100);
        Diagnosis old = new Diagnosis(UUID.randomUUID(), LatencySloBreachDetector.NAME, NODE, Severity.CRITICAL, 1.0,
                                      now - 600_001, now, "", Map.of(), null);
        for (int i = 0; i < 30; i++)
        {
            now += SENSOR;
            put(Signals.CLIENT_READ_LATENCY_P99_MICROS, NODE, 20_000);   // above the SLO: learned only because relearning
            put(Signals.CLIENT_READ_OPS_PER_SEC, NODE, 100);
            view.setActiveDiagnoses(List.of(old));
            d.slo().observe(view, 120_000);
        }
        assertEquals(20_000, d.slo().baselineMicros(NODE, 0).getAsDouble(), 0);
        assertEquals(60_000, d.slo().sloMicros(NODE, 0).getAsDouble(), 0);
    }

    @Test
    public void operatorSloWinsAndTheLearnedOneIsEvidence()
    {
        AutonomicConfig c = learning();
        c.slo.read_latency_p99 = new DurationSpec.IntMillisecondsBound("50ms");
        LatencySloBreachDetector d = detector(c, 1);
        assertEquals(50_000, d.slo().sloMicros(NODE, 0).getAsDouble(), 0); // set from the start: no cold start
        ticks(d, 13, 2_000, 100);
        assertEquals(LatencySlo.Source.OPERATOR, d.slo().source(NODE, 0));
        assertEquals(6_000, d.slo().learnedSloMicros(NODE, 0).getAsDouble(), 0);
        assertTrue(tick(d, 20_000, 100).isEmpty());                         // above the learned SLO, below the operator's
        List<Diagnosis> out = tick(d, 60_000, 100);
        assertEquals(1, out.size());
        assertEquals("operator", out.get(0).evidence.get("read_slo_source"));
        assertEquals("6000", out.get(0).evidence.get("read_slo_learned_micros"));
        assertTrue(d.slo().status().get("latency_slo.read").startsWith("operator 50.0 ms; learned 6.0 ms"));
        // the operator SLO is judged whatever the traffic, as before
        assertEquals(1, tick(d, 60_000, 0).size());
    }

    @Test
    public void aClassWithoutTrafficLearnsNothingAndIsNotJudged()
    {
        LatencySloBreachDetector d = detector(learning(), 1);
        assertTrue(ticks(d, 30, 2_000, 5).isEmpty());          // 5 ops/s, under guard_min_ops_per_sec
        assertEquals(0, d.slo().samples(NODE, 0));
        assertFalse(d.slo().sloMicros(NODE, 0).isPresent());
        ticks(d, 13, 2_000, 100);
        assertTrue(d.slo().sloMicros(NODE, 0).isPresent());
        // traffic stops; the decaying p99 of a handful of slow operations is not a breach
        assertTrue(ticks(d, 5, 80_000, 1).isEmpty());
        assertEquals(2_000, d.slo().baselineMicros(NODE, 0).getAsDouble(), 0);
    }

    @Test
    public void tablesAreLearnedPerTable()
    {
        LatencySloBreachDetector d = detector(learning(), 1);
        Subject other = Subject.table("ks", "u");
        for (int i = 0; i < 13; i++)
        {
            now += SENSOR;
            put(Signals.TABLE_WRITE_LATENCY_P99_MICROS, T, 1_000);
            put(Signals.TABLE_WRITE_OPS_PER_SEC, T, 50);
            put(Signals.TABLE_WRITE_LATENCY_P99_MICROS, other, 4_000);
            put(Signals.TABLE_WRITE_OPS_PER_SEC, other, 50);
            assertTrue(d.analyze(view).isEmpty());
        }
        assertEquals(5_000, d.slo().sloMicros(T, 1).getAsDouble(), 0);       // floor
        assertEquals(12_000, d.slo().sloMicros(other, 1).getAsDouble(), 0);
        assertFalse(d.slo().sloMicros(T, 0).isPresent());                    // no reads: no read SLO
        assertEquals("2 learned of 2", d.slo().status().get("latency_slo.table_classes"));
    }

    @Test
    public void baselinesSurviveARestartThroughLocalState()
    {
        AutonomicConfig c = learning();
        LatencySloBreachDetector d = detector(c, 1);
        ticks(d, 13, 2_000, 100);
        Map<String, String> written = d.slo().toPersist(now);
        assertEquals(Map.of("latency_slo/read/NODE", "v1:2000@" + now + "@-"), written);
        assertTrue(d.slo().toPersist(now + 1000).isEmpty());                // at most every PERSIST_INTERVAL_MILLIS

        LatencySloBreachDetector restarted = detector(c, 1);
        assertEquals(1, restarted.slo().restore(written, now + 60_000));
        assertEquals(6_000, restarted.slo().sloMicros(NODE, 0).getAsDouble(), 0); // no cold start
        assertEquals(1, tick(restarted, 20_000, 100).size());
        // older than history_ttl (30 days), or malformed: ignored
        LatencySloBreachDetector late = detector(c, 1);
        assertEquals(0, late.slo().restore(written, now + 31L * 24 * 3600 * 1000));
        assertEquals(0, late.slo().restore(Map.of("latency_slo/read/NODE", "x", "latency_slo/bad", "1@1"), now));
        // the unversioned format of the first build is ignored
        assertEquals(0, late.slo().restore(Map.of("latency_slo/read/NODE", "2000@" + now), now));
    }

    /** A suspect run that never became a diagnosis must not stop learning (and persisting) for ever. */
    @Test
    public void aSuspectRunWithoutADiagnosisIsRelearnedAndNotRepersisted()
    {
        LatencySloBreachDetector d = detector(learning(), 4);
        ticks(d, 13, 2_000, 100);
        assertEquals(1, d.slo().toPersist(now).size());
        assertTrue(ticks(d, 2, 6_000, 100).isEmpty());     // touches the SLO for two evaluations: no diagnosis
        // then settles at 0.9x the SLO, between clear and raise, for longer than relearn_after (10 minutes here)
        for (int i = 0; i < 60; i++)
            assertTrue(tick(d, 5_400, 100).isEmpty());
        // nothing new learned in those 5 minutes: nothing is written again (the stored time must not be refreshed)
        assertTrue(d.slo().toPersist(now).isEmpty());
        assertEquals(2_000, d.slo().baselineMicros(NODE, 0).getAsDouble(), 0);
        for (int i = 0; i < 100; i++)
            assertTrue(tick(d, 5_400, 100).isEmpty());
        assertEquals(5_400, d.slo().baselineMicros(NODE, 0).getAsDouble(), 0);
        assertEquals(1, d.slo().toPersist(now).size());
    }

    /** Restored rows not seen again are forgotten; a recreated table does not inherit the old baseline. */
    @Test
    public void restoredRowsAgeOutAndARecreatedTableStartsOver()
    {
        AutonomicConfig c = learning();
        ThresholdDetector.Settings s = LatencySloBreachDetector.settings(Map.of("for_evaluations", 1));
        LatencySlo.Settings ls = LatencySlo.Settings.fromConfig(c, s.maxSubjects, s.raise, s.clear);
        Map<String, String> stored = Map.of("latency_slo/write/TABLE:ks.t", "v1:1000@" + now + "@id1");

        LatencySlo same = new LatencySlo(ls, subject -> "id1");
        assertEquals(1, same.restore(stored, now));
        assertTrue(same.baselineMicros(T, 1).isPresent());
        now += 600_001;   // relearn_after with no sample of the table
        same.observe(view, 120_000);
        assertFalse(same.baselineMicros(T, 1).isPresent());

        LatencySlo recreated = new LatencySlo(ls, subject -> "id2");
        assertEquals(0, recreated.restore(stored, now));

        // recreated while running: the history of the old table is dropped
        String[] id = { "id1" };
        LatencySloBreachDetector d = new LatencySloBreachDetector(s, new LatencySlo(ls, subject -> id[0]));
        for (int i = 0; i < 13; i++)
        {
            now += SENSOR;
            put(Signals.TABLE_WRITE_LATENCY_P99_MICROS, T, 1_000);
            put(Signals.TABLE_WRITE_OPS_PER_SEC, T, 50);
            d.analyze(view);
        }
        assertTrue(d.slo().baselineMicros(T, 1).isPresent());
        id[0] = "id2";
        now += SENSOR;
        put(Signals.TABLE_WRITE_LATENCY_P99_MICROS, T, 1_000);
        put(Signals.TABLE_WRITE_OPS_PER_SEC, T, 50);
        d.analyze(view);
        assertFalse(d.slo().baselineMicros(T, 1).isPresent());
        assertEquals(1, d.slo().samples(T, 1));
    }

    /** Invalid learned-SLO settings do not break the build of the detectors when neither uses them. */
    @Test
    public void invalidLearnedSettingsDoNotMatterWhenBothDetectorsAreDisabled()
    {
        AutonomicConfig c = new AutonomicConfig();
        c.slo.learned_multiplier = 0.5;
        c.detectors.put(LatencySloBreachDetector.NAME, new java.util.HashMap<>(Map.of("enabled", false)));
        c.detectors.put(DegradedSelfDetector.NAME, new java.util.HashMap<>(Map.of("enabled", false)));
        assertTrue(Detectors.build(c).stream().noneMatch(x -> x instanceof LatencySloBreachDetector || x instanceof DegradedSelfDetector));
    }

    /** An unjudged class's stale p99 is written so that the policies' ratio parses it as 0. */
    @Test
    public void anUnjudgedClassIsMarkedInTheEvidence()
    {
        LatencySloBreachDetector d = detector(learning(), 1);
        for (int i = 0; i < 13; i++)
        {
            now += SENSOR;
            put(Signals.CLIENT_READ_LATENCY_P99_MICROS, NODE, 2_000);
            put(Signals.CLIENT_READ_OPS_PER_SEC, NODE, 100);
            put(Signals.CLIENT_WRITE_LATENCY_P99_MICROS, NODE, 2_000);
            put(Signals.CLIENT_WRITE_OPS_PER_SEC, NODE, 100);
            d.analyze(view);
        }
        now += SENSOR;
        put(Signals.CLIENT_READ_LATENCY_P99_MICROS, NODE, 20_000);
        put(Signals.CLIENT_READ_OPS_PER_SEC, NODE, 100);
        put(Signals.CLIENT_WRITE_LATENCY_P99_MICROS, NODE, 51_000);   // decaying p99 of a class that went idle
        put(Signals.CLIENT_WRITE_OPS_PER_SEC, NODE, 2);
        Diagnosis x = d.analyze(view).get(0);
        assertEquals("51000 us (write slo unjudged)", x.evidence.get("client.write_latency_p99_micros"));
        assertEquals("20000 us (read slo 6000 us)", x.evidence.get("client.read_latency_p99_micros"));
    }
}
