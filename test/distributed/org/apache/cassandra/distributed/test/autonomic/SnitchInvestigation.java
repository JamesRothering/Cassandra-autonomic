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

import java.io.File;
import java.io.PrintWriter;
import java.lang.reflect.Field;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.Consumer;

import com.codahale.metrics.ExponentiallyDecayingReservoir;
import com.google.common.util.concurrent.Uninterruptibles;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;

import static net.bytebuddy.matcher.ElementMatchers.named;

/**
 * Spike: why does one healthy peer score 1.0 (the worst) at node 1's dynamic snitch? Same workload as
 * {@link ClusterSizeFeasibilityTest}, with node 1 instrumented: every latency sample its snitch receives (peer,
 * latency, timeout or reply, caller), and once a second each peer's score, sample count, sample median and gossiped
 * severity. The test side counts the READ_REQ messages node 1 sends to each peer per second. Output: CSV files under
 * {@code build/snitch-investigation/<name>/}.
 */
public abstract class SnitchInvestigation extends TestBaseImpl
{
    static final int NODES = 9;
    static final int SLOW = 7;

    protected void run(String name, Consumer<IInstanceConfig> config) throws Throwable
    {
        File dir = new File("build/snitch-investigation/" + name + '-' + System.currentTimeMillis()).getAbsoluteFile();
        dir.mkdirs();
        String path = dir.getPath();
        AtomicLongArray reads = new AtomicLongArray(NODES + 1);
        Queue<String> readLog = new ConcurrentLinkedQueue<>();
        Queue<String> phases = new ConcurrentLinkedQueue<>();
        phase(phases, "build");
        try (Cluster cluster = Cluster.build(NODES)
                                      .withConfig(c -> { c.with(Feature.NETWORK, Feature.GOSSIP); config.accept(c); })
                                      .withInstanceInitializer(Trace::install)
                                      .start())
        {
            phase(phases, "started");
            cluster.get(1).runOnInstance(Timeline::start);
            cluster.filters().outbound().verbs(Verb.READ_REQ.id).from(1).messagesMatching((from, to, msg) -> {
                reads.incrementAndGet(to);
                return false;
            }).drop();
            AtomicBoolean done = new AtomicBoolean();
            Thread counter = new Thread(() -> {
                while (!done.get())
                {
                    Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
                    StringBuilder sb = new StringBuilder().append(System.currentTimeMillis());
                    for (int n = 1; n <= NODES; n++)
                        sb.append(',').append(reads.getAndSet(n, 0));
                    readLog.add(sb.toString());
                }
            });
            counter.setDaemon(true);
            counter.start();

            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE ks.t (k int PRIMARY KEY, v int)");
            phase(phases, "schema");
            for (int k = 0; k < 3000; k++)
                cluster.coordinator(1).execute("INSERT INTO ks.t (k, v) VALUES (?, ?)", ConsistencyLevel.QUORUM, k, k);
            phase(phases, "writes");
            for (int k = 0; k < 3000; k++)
                cluster.coordinator(1).execute("SELECT v FROM ks.t WHERE k = ?", ConsistencyLevel.QUORUM, k);
            phase(phases, "baseline-reads");
            cluster.filters().outbound().verbs(Verb.READ_RSP.id).from(SLOW).messagesMatching((from, to, msg) -> {
                Uninterruptibles.sleepUninterruptibly(30, TimeUnit.MILLISECONDS);
                return false;
            }).drop();
            for (int round = 0; round < 3; round++)
                for (int k = 0; k < 3000; k++)
                    cluster.coordinator(1).execute("SELECT v FROM ks.t WHERE k = ?", ConsistencyLevel.QUORUM, k);
            phase(phases, "delayed-reads");
            done.set(true);

            StringBuilder nodes = new StringBuilder("node,address,generation,cms\n");
            for (int n = 1; n <= NODES; n++)
            {
                String address = cluster.get(n).broadcastAddress().getAddress().getHostAddress();
                nodes.append(n).append(',').append(address).append(',')
                     .append(cluster.get(1).callOnInstance(() -> Timeline.generation(address))).append(',')
                     .append(cluster.get(1).callOnInstance(() -> Timeline.isCms(address))).append('\n');
            }
            write(path + "/nodes.csv", nodes.toString());
            write(path + "/ring.txt", cluster.get(1).nodetoolResult("ring").getStdout());
            cluster.get(1).runOnInstance(() -> Trace.dump(path + "/samples-instance.csv"));
            Trace.dump(path + "/samples-test.csv");
            cluster.get(1).runOnInstance(() -> Timeline.dump(path + "/timeline.csv"));
            write(path + "/reads.csv", "ms,n1,n2,n3,n4,n5,n6,n7,n8,n9\n" + String.join("\n", readLog) + '\n');
            write(path + "/phases.csv", "ms,phase\n" + String.join("\n", phases) + '\n');
            System.out.println("SNITCH-INVESTIGATION output in " + path);
        }
    }

    private static void phase(Queue<String> phases, String name)
    {
        phases.add(System.currentTimeMillis() + "," + name);
    }

    static void write(String file, String content)
    {
        try (PrintWriter w = new PrintWriter(file))
        {
            w.print(content);
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
    }

    /** Records every latency sample node 1's dynamic snitch receives. */
    public static class Trace
    {
        static final Queue<String> samples = new ConcurrentLinkedQueue<>();

        public static void install(ClassLoader cl, int node)
        {
            if (node != 1)
                return;
            new ByteBuddy().rebase(DynamicEndpointSnitch.class)
                           .method(named("receiveTiming"))
                           .intercept(MethodDelegation.to(Trace.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void receiveTiming(InetAddressAndPort host, long latency, TimeUnit unit, @SuperCall Callable<Void> zuper) throws Exception
        {
            String caller = StackWalker.getInstance().walk(frames -> frames
                .filter(f -> !f.getClassName().startsWith("org.apache.cassandra.locator.DynamicEndpointSnitch")
                             && !f.getClassName().startsWith("org.apache.cassandra.net.LatencySubscribers")
                             && !f.getClassName().contains("SnitchInvestigation"))
                .findFirst().map(f -> f.getClassName().substring(f.getClassName().lastIndexOf('.') + 1) + '.' + f.getMethodName())
                .orElse("?"));
            samples.add(System.currentTimeMillis() + "," + host.getHostAddress(false) + ',' + unit.toMicros(latency) + ','
                        + unit.toMillis(latency) + ',' + caller);
            zuper.call();
        }

        public static void dump(String file)
        {
            write(file, "ms,peer,latency_us,recorded_ms,caller\n" + String.join("\n", samples) + '\n');
        }
    }

    /** Once a second: node 1's score, sample count, sample median and gossiped severity for each peer. */
    public static class Timeline
    {
        static final Queue<String> rows = new ConcurrentLinkedQueue<>();

        public static void start()
        {
            Thread t = new Thread(() -> {
                while (true)
                {
                    try
                    {
                        DynamicEndpointSnitch snitch = (DynamicEndpointSnitch) DatabaseDescriptor.getNodeProximity();
                        Field f = DynamicEndpointSnitch.class.getDeclaredField("samples");
                        f.setAccessible(true);
                        @SuppressWarnings("unchecked")
                        Map<InetAddressAndPort, ExponentiallyDecayingReservoir> samples = (Map<InetAddressAndPort, ExponentiallyDecayingReservoir>) f.get(snitch);
                        Map<String, Double> scores = snitch.getScoresWithPort();
                        Map<String, String> seen = new ConcurrentHashMap<>();
                        long now = System.currentTimeMillis();
                        for (Map.Entry<InetAddressAndPort, ExponentiallyDecayingReservoir> e : samples.entrySet())
                        {
                            InetAddressAndPort ep = e.getKey();
                            Double score = scores.get(ep.toString(true));
                            rows.add(now + "," + ep.getHostAddress(false) + ',' + score + ',' + e.getValue().size() + ','
                                     + e.getValue().getSnapshot().getMedian() + ',' + DynamicEndpointSnitch.getSeverity(ep));
                            seen.put(ep.toString(true), "");
                        }
                        for (Map.Entry<String, Double> e : scores.entrySet())
                            if (!seen.containsKey(e.getKey()))
                                rows.add(now + "," + e.getKey() + ',' + e.getValue() + ",0,,");
                    }
                    catch (Throwable e)
                    {
                        rows.add(System.currentTimeMillis() + ",error," + e + ",,,");
                    }
                    Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
                }
            }, "snitch-timeline");
            t.setDaemon(true);
            t.start();
        }

        public static String generation(String address)
        {
            try
            {
                EndpointState s = Gossiper.instance.getEndpointStateForEndpoint(InetAddressAndPort.getByName(address));
                return s == null ? "" : String.valueOf(s.getHeartBeatState().getGeneration());
            }
            catch (Exception e)
            {
                return "error";
            }
        }

        public static boolean isCms(String address)
        {
            try
            {
                return ClusterMetadata.current().isCMSMember(InetAddressAndPort.getByName(address));
            }
            catch (Exception e)
            {
                return false;
            }
        }

        public static void dump(String file)
        {
            write(file, "ms,peer,score,sample_count,sample_median_ms,severity\n" + String.join("\n", rows) + '\n');
        }
    }
}
