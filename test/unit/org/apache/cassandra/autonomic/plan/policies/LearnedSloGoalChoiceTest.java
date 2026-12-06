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
package org.apache.cassandra.autonomic.plan.policies;

import java.util.List;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.autonomic.analyze.ThresholdDetector;
import org.apache.cassandra.autonomic.analyze.detectors.LatencySlo;
import org.apache.cassandra.autonomic.analyze.detectors.LatencySloBreachDetector;
import org.apache.cassandra.autonomic.config.AutonomicConfig;
import org.apache.cassandra.autonomic.knowledge.InMemoryKnowledgeView;
import org.apache.cassandra.autonomic.knowledge.ObservationStore;
import org.apache.cassandra.autonomic.model.Diagnosis;
import org.apache.cassandra.autonomic.model.Observation;
import org.apache.cassandra.autonomic.model.SignalId;
import org.apache.cassandra.autonomic.model.Subject;
import org.apache.cassandra.autonomic.monitor.sensors.Signals;
import org.apache.cassandra.config.DurationSpec;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * The policies that answer a latency breach pick the worse class (read or write) from its evidence
 * ({@link YieldBackgroundPolicy#writeWorse}). With a learned SLO, a class that has gone almost idle is not judged; its
 * decaying p99 (here 51 ms against a 6 ms SLO) must not be chosen as the goal over the class that breached.
 */
public class LearnedSloGoalChoiceTest
{
    private static final Subject NODE = Subject.node();

    private final ObservationStore store = new ObservationStore(64, 100);
    private long now = 1_000_000;
    private final InMemoryKnowledgeView view = new InMemoryKnowledgeView(store, () -> now);

    private void put(SignalId signal, double value)
    {
        store.accept(new Observation(signal, NODE, now, value));
    }

    private void interval(double readP99, double readOps, double writeP99, double writeOps)
    {
        now += 5_000;
        put(Signals.CLIENT_READ_LATENCY_P99_MICROS, readP99);
        put(Signals.CLIENT_READ_OPS_PER_SEC, readOps);
        put(Signals.CLIENT_WRITE_LATENCY_P99_MICROS, writeP99);
        put(Signals.CLIENT_WRITE_OPS_PER_SEC, writeOps);
    }

    @Test
    public void anIdleClassIsNotTheGoalOfAReadBreach()
    {
        AutonomicConfig c = new AutonomicConfig();
        c.slo.learning_window = new DurationSpec.IntMillisecondsBound("120s");
        c.slo.min_learning = new DurationSpec.IntMillisecondsBound("60s");
        ThresholdDetector.Settings s = LatencySloBreachDetector.settings(Map.of("for_evaluations", 1));
        LatencySloBreachDetector d = new LatencySloBreachDetector(s, new LatencySlo(LatencySlo.Settings.fromConfig(c, s.maxSubjects, s.raise, s.clear)));
        for (int i = 0; i < 13; i++)
        {
            interval(2_000, 100, 2_000, 100);
            d.analyze(view);
        }
        interval(20_000, 100, 51_000, 2);
        List<Diagnosis> out = d.analyze(view);
        assertEquals(1, out.size());
        assertFalse("the idle write class was chosen: " + out.get(0).evidence, YieldBackgroundPolicy.writeWorse(out.get(0)));
    }
}
