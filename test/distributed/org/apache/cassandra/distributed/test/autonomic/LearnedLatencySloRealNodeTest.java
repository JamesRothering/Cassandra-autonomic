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
package org.apache.cassandra.distributed.test.autonomic;

import java.util.Arrays;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.implementation.bind.annotation.This;

import org.junit.Test;

import org.apache.cassandra.autonomic.AutonomicService;
import org.apache.cassandra.autonomic.knowledge.Series;
import org.apache.cassandra.autonomic.model.SignalId;
import org.apache.cassandra.autonomic.model.Subject;
import org.apache.cassandra.autonomic.monitor.sensors.Signals;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.test.autonomic.scenario.ScenarioSupport.describe;
import static org.apache.cassandra.distributed.test.autonomic.scenario.ScenarioSupport.diagnoses;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * G-4, real pressure on a real node (docs/plan/learned-latency-slo.md). One node, the layer live (not dry run) with
 * the actuators that answer a latency breach enabled (compaction_throughput, read_pool, request_throttle), no operator
 * SLO, and the shipped learned-SLO settings (multiplier 3, floor 5 ms, traffic floor 10 ops/s, for_evaluations 4)
 * except a learning window shortened from 1 h to 60 s (min_learning 30 s) so the test fits in minutes.
 * <ol>
 * <li>Healthy: a client sends {@link #RATE} reads and {@link #RATE} writes a second. The node learns its read and write
 * SLO; for {@link #HEALTHY_MILLIS} after that no {@code latency_slo_breach} or {@code degraded_self} is raised and the
 * layer takes no action at all.</li>
 * <li>Degraded: reads of the test table take {@link SlowReadOnce#READ_MILLIS} more (a ByteBuddy delay of the local
 * read, as a slow disk would). A node-wide {@code latency_slo_breach} judged against the learned read SLO is raised,
 * and the learned SLO does not move while it is open.</li>
 * </ol>
 * The p99 samples of both phases are printed with the learned values.
 */
public class LearnedLatencySloRealNodeTest extends TestBaseImpl
{
    private static final String KS = "slo_learn";
    private static final int RATE = 100;
    private static final int KEYS = 1000;
    private static final int MAX_IN_FLIGHT = 40;
    private static final long LEARN_DEADLINE_MILLIS = 150_000;
    private static final long HEALTHY_MILLIS = 120_000;
    private static final long BREACH_DEADLINE_MILLIS = 90_000;

    /** Adds {@code READ_MILLIS} to each local read of {@link #KS}, once enabled. */
    public static class SlowReadOnce
    {
        static final AtomicBoolean enabled = new AtomicBoolean();
        static final int READ_MILLIS = 20;

        static void install(ClassLoader cl, int nodeNumber)
        {
            new ByteBuddy().rebase(ReadCommand.class)
                           .method(named("executeLocally").and(takesArguments(2)))
                           .intercept(MethodDelegation.to(SlowReadOnce.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static UnfilteredPartitionIterator executeLocally(@This ReadCommand command, @SuperCall Callable<UnfilteredPartitionIterator> zuper) throws Exception
        {
            if (enabled.get() && KS.equals(command.metadata().keyspace))
                TimeUnit.MILLISECONDS.sleep(READ_MILLIS);
            return zuper.call();
        }
    }

    private static void config(IInstanceConfig c)
    {
        c.set("autonomic.enabled", true)
         .set("autonomic.dry_run", false)
         .set("autonomic.startup_grace", "1s")
         .set("autonomic.monitor_interval", "500ms")
         .set("autonomic.analyze_interval", "500ms")
         .set("autonomic.sampling.enabled", false)
         .set("autonomic.slo.learning_window", "60s")
         .set("autonomic.slo.min_learning", "30s")
         .set("autonomic.actuators", Map.of("compaction_throughput", Map.of("enabled", true),
                                            "read_pool", Map.of("enabled", true),
                                            "request_throttle", Map.of("enabled", true)));
    }

    private static String status(Cluster cluster, String key)
    {
        return cluster.get(1).callOnInstance(() -> AutonomicService.instance.getStatus().get(key));
    }

    private static double[] series(Cluster cluster, SignalId signal, long lookbackMillis)
    {
        String name = signal.name;
        return cluster.get(1).callOnInstance(() -> {
            Series s = AutonomicService.instance.knowledge().series(SignalId.of(name), Subject.node(), lookbackMillis);
            return s.values.clone();
        });
    }

    /** {@code [baseline, learned slo]} of the node's read (0) or write (1) class in microseconds, NaN if not learned. */
    private static double[] learned(Cluster cluster, int op)
    {
        return cluster.get(1).callOnInstance(() -> {
            org.apache.cassandra.autonomic.analyze.detectors.LatencySlo slo = AutonomicService.instance.latencySlo();
            return new double[]{ slo.baselineMicros(Subject.node(), op).orElse(Double.NaN), slo.learnedSloMicros(Subject.node(), op).orElse(Double.NaN) };
        });
    }

    private static Object[][] allActions(Cluster cluster)
    {
        return cluster.coordinator(1).execute("SELECT actuator, state, params FROM system_autonomic.actions", ConsistencyLevel.ONE);
    }

    private static Object[] nodeBreach(Cluster cluster)
    {
        for (Object[] row : diagnoses(cluster, 1, "latency_slo_breach"))
            if ("NODE".equals(row[0]))
                return row;
        return null;
    }

    @Test
    public void aHealthyNodeLearnsItsSloAndADegradedOneBreachesIt() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1).withConfig(LearnedLatencySloRealNodeTest::config)
                                           .withInstanceInitializer(SlowReadOnce::install).start()))
        {
            cluster.schemaChange("CREATE KEYSPACE " + KS + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE " + KS + ".t (id int PRIMARY KEY, v int)");
            for (int id = 0; id < KEYS; id++)
                cluster.coordinator(1).execute("INSERT INTO " + KS + ".t (id, v) VALUES (?, ?)", ConsistencyLevel.ONE, id, id);

            AtomicBoolean stop = new AtomicBoolean();
            AtomicInteger inFlight = new AtomicInteger();
            AtomicLong sent = new AtomicLong();
            AtomicLong failed = new AtomicLong();
            Thread client = new Thread(() -> {
                Random random = new Random(7);
                long start = System.nanoTime();
                while (!stop.get())
                {
                    long due = (System.nanoTime() - start) * RATE / 1_000_000_000L;
                    for (long n = sent.get(); n < due; n = sent.incrementAndGet())
                    {
                        if (inFlight.get() >= MAX_IN_FLIGHT)
                        {
                            sent.set(due);
                            break;
                        }
                        inFlight.addAndGet(2);
                        int id = random.nextInt(KEYS);
                        cluster.coordinator(1).executeWithResult((result, error) -> {
                            inFlight.decrementAndGet();
                            if (error != null)
                                failed.incrementAndGet();
                        }, "SELECT v FROM " + KS + ".t WHERE id = ?", ConsistencyLevel.ONE, id);
                        cluster.coordinator(1).executeWithResult((result, error) -> {
                            inFlight.decrementAndGet();
                            if (error != null)
                                failed.incrementAndGet();
                        }, "UPDATE " + KS + ".t SET v = ? WHERE id = ?", ConsistencyLevel.ONE, (int) n, id);
                    }
                    try
                    {
                        Thread.sleep(5);
                    }
                    catch (InterruptedException e)
                    {
                        return;
                    }
                }
            }, "learned-slo-client");
            client.start();
            try
            {
                // 1. healthy: the node learns its read and write SLO
                long began = System.currentTimeMillis();
                while (Double.isNaN(learned(cluster, 0)[1]) || Double.isNaN(learned(cluster, 1)[1]))
                {
                    assertTrue("no SLO learned after " + LEARN_DEADLINE_MILLIS + " ms: read " + status(cluster, "latency_slo.read")
                               + ", write " + status(cluster, "latency_slo.write"), System.currentTimeMillis() - began < LEARN_DEADLINE_MILLIS);
                    Thread.sleep(1000);
                }
                long learnedAfter = System.currentTimeMillis() - began;
                Thread.sleep(HEALTHY_MILLIS);
                double[] read = learned(cluster, 0);
                double[] write = learned(cluster, 1);
                double[] readP99 = series(cluster, Signals.CLIENT_READ_LATENCY_P99_MICROS, HEALTHY_MILLIS);
                double[] writeP99 = series(cluster, Signals.CLIENT_WRITE_LATENCY_P99_MICROS, HEALTHY_MILLIS);
                System.out.printf("LEARNED_SLO healthy: learned after %d ms; read baseline %.0f us slo %.0f us, max p99/baseline %.2f, p99 %s;" +
                                  " write baseline %.0f us slo %.0f us, max p99/baseline %.2f, p99 %s; sent %d failed %d%n",
                                  learnedAfter, read[0], read[1], max(readP99) / read[0], Arrays.toString(readP99),
                                  write[0], write[1], max(writeP99) / write[0], Arrays.toString(writeP99), sent.get(), failed.get());
                assertEquals("latency_slo_breach on a healthy node: " + describe(diagnoses(cluster, 1, "latency_slo_breach")),
                             0, diagnoses(cluster, 1, "latency_slo_breach").length);
                assertEquals("degraded_self on a healthy node", 0, diagnoses(cluster, 1, "degraded_self").length);
                assertEquals("the layer acted on a healthy node: " + describe(allActions(cluster)), 0, allActions(cluster).length);

                // 2. degraded: every read of the table is 20 ms slower
                cluster.get(1).runOnInstance(() -> SlowReadOnce.enabled.set(true));
                long slowFrom = System.currentTimeMillis();
                Object[] breach = null;
                while (breach == null)
                {
                    assertTrue("no node latency_slo_breach " + BREACH_DEADLINE_MILLIS + " ms after the delay: read p99 "
                               + Arrays.toString(series(cluster, Signals.CLIENT_READ_LATENCY_P99_MICROS, BREACH_DEADLINE_MILLIS))
                               + ", " + status(cluster, "latency_slo.read"), System.currentTimeMillis() - slowFrom < BREACH_DEADLINE_MILLIS);
                    Thread.sleep(500);
                    breach = nodeBreach(cluster);
                }
                long breachAfter = System.currentTimeMillis() - slowFrom;
                double[] atBreach = learned(cluster, 0);
                Thread.sleep(15_000);   // the breach stays open; nothing is learned meanwhile
                double[] during = learned(cluster, 0);
                System.out.printf("LEARNED_SLO degraded: breach after %d ms: %s; read p99 %s; learned read slo before the delay %.0f us, at the breach %.0f us, 15 s into it %.0f us%n",
                                  breachAfter, Arrays.deepToString(breach), Arrays.toString(series(cluster, Signals.CLIENT_READ_LATENCY_P99_MICROS, breachAfter + 15_000)),
                                  read[1], atBreach[1], during[1]);
                @SuppressWarnings("unchecked")
                Map<String, String> evidence = (Map<String, String>) breach[3];
                assertEquals(evidence.toString(), "learned", evidence.get("read_slo_source"));
                // a p99 sample taken just after the delay began still describes the healthy reads (the p99 covers the
                // last ~90 s) and may be learned, moving the median by at most a bucket (buckets are ~20% apart); a
                // degraded sample (here ~100x the baseline) must not be, and nothing moves while the breach is open
                assertTrue("the learned SLO rose with the degradation: " + read[1] + " -> " + atBreach[1], atBreach[1] <= 1.25 * read[1]);
                assertEquals("the learned SLO moved during the breach", atBreach[1], during[1], 0.0);
            }
            finally
            {
                stop.set(true);
                client.join(30_000);
            }
        }
    }

    private static double max(double[] values)
    {
        double m = Double.NaN;
        for (double v : values)
            m = Double.isNaN(m) ? v : Math.max(m, v);
        return m;
    }
}
