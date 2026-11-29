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
import java.lang.reflect.Field;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import com.codahale.metrics.ExponentiallyDecayingReservoir;
import com.google.common.util.concurrent.Uninterruptibles;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.AllArguments;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.implementation.bind.annotation.This;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.reads.ReadCallback;
import org.apache.cassandra.tcm.ClusterMetadata;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

/**
 * Spike, round 2 of the snitch investigation: every node instrumented, reads coordinated round-robin by every node.
 * Per node: every latency sample its dynamic snitch receives; every read request it sends (table, kind, consistency
 * level, callback, calling code) and the reply to it; once a second each peer's score, sample count and median. The
 * test side counts read requests per sender and receiver per second. Output: CSV files under
 * {@code build/snitch-investigation/<name>/}.
 */
public abstract class SnitchAllNodesInvestigation extends TestBaseImpl
{
    protected void run(String name, int nodes, int slow, Consumer<IInstanceConfig> config) throws Throwable
    {
        File dir = new File("build/snitch-investigation/" + name + '-' + System.currentTimeMillis()).getAbsoluteFile();
        dir.mkdirs();
        String path = dir.getPath();
        AtomicLongArray reads = new AtomicLongArray((nodes + 1) * (nodes + 1));
        Queue<String> readLog = new ConcurrentLinkedQueue<>();
        Queue<String> phases = new ConcurrentLinkedQueue<>();
        phase(phases, "build");
        try (Cluster cluster = Cluster.build(nodes)
                                      .withConfig(c -> { c.with(Feature.NETWORK, Feature.GOSSIP); config.accept(c); })
                                      .withInstanceInitializer(Hooks::install)
                                      .start())
        {
            phase(phases, "started");
            for (int n = 1; n <= nodes; n++)
                cluster.get(n).runOnInstance(Hooks::startTimeline);
            int size = nodes;
            cluster.filters().outbound().verbs(Verb.READ_REQ.id).messagesMatching((from, to, msg) -> {
                reads.incrementAndGet(from * (size + 1) + to);
                return false;
            }).drop();
            AtomicBoolean done = new AtomicBoolean();
            Thread counter = new Thread(() -> {
                while (!done.get())
                {
                    Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
                    long now = System.currentTimeMillis();
                    for (int from = 1; from <= size; from++)
                        for (int to = 1; to <= size; to++)
                        {
                            long c = reads.getAndSet(from * (size + 1) + to, 0);
                            if (c > 0)
                                readLog.add(now + "," + from + ',' + to + ',' + c);
                        }
                }
            });
            counter.setDaemon(true);
            counter.start();

            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE ks.t (k int PRIMARY KEY, v int)");
            phase(phases, "schema");
            for (int k = 0; k < 3000; k++)
                cluster.coordinator(k % nodes + 1).execute("INSERT INTO ks.t (k, v) VALUES (?, ?)", ConsistencyLevel.QUORUM, k, k);
            phase(phases, "writes");
            for (int k = 0; k < 3000; k++)
                cluster.coordinator(k % nodes + 1).execute("SELECT v FROM ks.t WHERE k = ?", ConsistencyLevel.QUORUM, k);
            phase(phases, "baseline-reads");
            cluster.filters().outbound().verbs(Verb.READ_RSP.id).from(slow).messagesMatching((from, to, msg) -> {
                Uninterruptibles.sleepUninterruptibly(30, TimeUnit.MILLISECONDS);
                return false;
            }).drop();
            for (int round = 0; round < 3; round++)
                for (int k = 0; k < 3000; k++)
                    cluster.coordinator((k + round) % nodes + 1).execute("SELECT v FROM ks.t WHERE k = ?", ConsistencyLevel.QUORUM, k);
            phase(phases, "delayed-reads");
            done.set(true);

            StringBuilder nodeRows = new StringBuilder("node,address,cms\n");
            for (int n = 1; n <= nodes; n++)
            {
                String address = cluster.get(n).broadcastAddress().getAddress().getHostAddress();
                nodeRows.append(n).append(',').append(address).append(',')
                        .append(cluster.get(1).callOnInstance(() -> Hooks.isCms(address))).append('\n');
            }
            SnitchInvestigation.write(path + "/nodes.csv", nodeRows.toString());
            for (int n = 1; n <= nodes; n++)
            {
                int node = n;
                cluster.get(n).runOnInstance(() -> Hooks.dump(path, node));
            }
            SnitchInvestigation.write(path + "/reads.csv", "ms,from,to,count\n" + String.join("\n", readLog) + '\n');
            SnitchInvestigation.write(path + "/phases.csv", "ms,phase\n" + String.join("\n", phases) + '\n');
            System.out.println("SNITCH-INVESTIGATION output in " + path);
        }
    }

    private static void phase(Queue<String> phases, String name)
    {
        phases.add(System.currentTimeMillis() + "," + name);
    }

    /** Hooks installed in every node. Each node loads its own copy of this class, so the queues are per node. */
    public static class Hooks
    {
        static final Queue<String> samples = new ConcurrentLinkedQueue<>();
        static final Queue<String> sends = new ConcurrentLinkedQueue<>();
        static final Queue<String> replies = new ConcurrentLinkedQueue<>();
        static final Queue<String> timeline = new ConcurrentLinkedQueue<>();
        static final AtomicInteger ownTableDetail = new AtomicInteger();

        public static void install(ClassLoader cl, int node)
        {
            new ByteBuddy().rebase(DynamicEndpointSnitch.class)
                           .method(named("receiveTiming"))
                           .intercept(MethodDelegation.to(SampleHook.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(MessagingService.class)
                           .method(named("sendWithCallback").and(takesArguments(4)))
                           .intercept(MethodDelegation.to(SendHook.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(ReadCallback.class)
                           .method(named("onResponse"))
                           .intercept(MethodDelegation.to(ReplyHook.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        static String table(ReadCommand c)
        {
            return c.metadata().keyspace + '.' + c.metadata().name;
        }

        /** True for the test's own table, whose reads are only counted after the first few (they are the workload). */
        static boolean detail(String table)
        {
            return !"ks.t".equals(table) || ownTableDetail.incrementAndGet() <= 20;
        }

        static String stack()
        {
            return StackWalker.getInstance().walk(frames -> frames
                .map(f -> f.getClassName().substring(f.getClassName().lastIndexOf('.') + 1) + '.' + f.getMethodName())
                .filter(s -> !s.contains("SnitchAllNodesInvestigation") && !s.startsWith("MessagingService")
                             && !s.contains("$auxiliary$") && !s.contains("$original$"))
                .limit(24)
                .collect(Collectors.joining(" < ")));
        }

        public static void startTimeline()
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
                        Map<InetAddressAndPort, ExponentiallyDecayingReservoir> s = (Map<InetAddressAndPort, ExponentiallyDecayingReservoir>) f.get(snitch);
                        Map<String, Double> scores = snitch.getScoresWithPort();
                        long now = System.currentTimeMillis();
                        for (Map.Entry<InetAddressAndPort, ExponentiallyDecayingReservoir> e : s.entrySet())
                            timeline.add(now + "," + e.getKey().getHostAddress(false) + ',' + scores.get(e.getKey().toString(true)) + ','
                                         + e.getValue().size() + ',' + e.getValue().getSnapshot().getMedian());
                    }
                    catch (Throwable e)
                    {
                        timeline.add(System.currentTimeMillis() + ",error," + e + ",,");
                    }
                    Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
                }
            }, "snitch-timeline");
            t.setDaemon(true);
            t.start();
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

        public static void dump(String path, int node)
        {
            SnitchInvestigation.write(path + "/samples-n" + node + ".csv", "ms,peer,latency_us,recorded_ms,caller\n" + String.join("\n", samples) + '\n');
            SnitchInvestigation.write(path + "/sends-n" + node + ".csv", "ns,ms,peer,callback_id,table,kind,cl,callback,stack\n" + String.join("\n", sends) + '\n');
            SnitchInvestigation.write(path + "/replies-n" + node + ".csv", "ns,ms,peer,callback_id,table\n" + String.join("\n", replies) + '\n');
            SnitchInvestigation.write(path + "/timeline-n" + node + ".csv", "ms,peer,score,sample_count,sample_median_ms\n" + String.join("\n", timeline) + '\n');
        }
    }

    public static class SampleHook
    {
        public static void receiveTiming(InetAddressAndPort host, long latency, TimeUnit unit, @SuperCall Callable<Void> zuper) throws Exception
        {
            String caller = StackWalker.getInstance().walk(frames -> frames
                .map(f -> f.getClassName().substring(f.getClassName().lastIndexOf('.') + 1) + '.' + f.getMethodName())
                .filter(s -> !s.startsWith("DynamicEndpointSnitch") && !s.startsWith("LatencySubscribers")
                             && !s.contains("SnitchAllNodesInvestigation") && !s.contains("$auxiliary$"))
                .findFirst().orElse("?"));
            Hooks.samples.add(System.currentTimeMillis() + "," + host.getHostAddress(false) + ',' + unit.toMicros(latency) + ','
                              + unit.toMillis(latency) + ',' + caller);
            zuper.call();
        }
    }

    public static class SendHook
    {
        public static void sendWithCallback(@AllArguments Object[] args, @SuperCall Callable<Void> zuper) throws Exception
        {
            try
            {
                Message<?> message = (Message<?>) args[0];
                if (message.verb() == Verb.READ_REQ && message.payload instanceof ReadCommand)
                {
                    ReadCommand command = (ReadCommand) message.payload;
                    String table = Hooks.table(command);
                    if (Hooks.detail(table))
                    {
                        Object cb = args[2];
                        String cl = cb instanceof ReadCallback ? String.valueOf(((ReadCallback<?, ?>) cb).consistencyLevel()) : "";
                        Hooks.sends.add(System.nanoTime() + "," + System.currentTimeMillis() + ','
                                        + ((InetAddressAndPort) args[1]).getHostAddress(false) + ',' + System.identityHashCode(cb) + ','
                                        + table + ',' + (command.isRangeRequest() ? "range" : "single") + ',' + cl + ','
                                        + cb.getClass().getSimpleName() + ",\"" + Hooks.stack() + '"');
                    }
                }
            }
            catch (Throwable t)
            {
                Hooks.sends.add(System.nanoTime() + ",,error,,," + t.toString().replace(',', ';') + ",,,");
            }
            zuper.call();
        }
    }

    public static class ReplyHook
    {
        public static void onResponse(@This Object self, @AllArguments Object[] args, @SuperCall Callable<Void> zuper) throws Exception
        {
            long ns = System.nanoTime();
            zuper.call();
            try
            {
                Message<?> message = (Message<?>) args[0];
                Field f = ReadCallback.class.getDeclaredField("command");
                f.setAccessible(true);
                String table = Hooks.table((ReadCommand) f.get(self));
                if (!"ks.t".equals(table) || Hooks.ownTableDetail.get() <= 20)
                    Hooks.replies.add(ns + "," + System.currentTimeMillis() + ',' + message.from().getHostAddress(false) + ','
                                      + System.identityHashCode(self) + ',' + table);
            }
            catch (Throwable t)
            {
                Hooks.replies.add(ns + ",,error,," + t.toString().replace(',', ';'));
            }
        }
    }
}
