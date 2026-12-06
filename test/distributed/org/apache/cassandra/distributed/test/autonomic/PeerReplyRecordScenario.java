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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.cassandra.autonomic.AutonomicService;
import org.apache.cassandra.autonomic.knowledge.KnowledgeView;
import org.apache.cassandra.autonomic.knowledge.Series;
import org.apache.cassandra.autonomic.model.SignalId;
import org.apache.cassandra.autonomic.model.Subject;
import org.apache.cassandra.autonomic.monitor.sensors.PeerLatencyRule;
import org.apache.cassandra.autonomic.monitor.sensors.Signals;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.locator.NodeProximity;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.LocalizeString;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Real-pressure scenario of FM-CLU-02 with the layer's own reply record (decision 11) and the 3-node rule (G-3):
 * replication factor 3, QUORUM, every node coordinating reads in turn (as {@code SnitchAllNodesInvestigation} on
 * {@code spike/cluster-size-feasibility}), the dynamic snitch at its default 10-minute reset, which is the setting
 * under which the snitch score raised a false "degraded" on a healthy node. Phases: writes, a baseline of reads, then
 * reads with one node's read replies delayed 30 ms (or some dropped, or nothing for a healthy control). Every 5 s each
 * node's record is sampled into {@code build/peer-reply-record/<run>/samples.csv}; the diagnoses of every node are
 * read at the end. Run one at a time on a machine with no other heavy process.
 */
final class PeerReplyRecordScenario
{
    enum Fault
    {
        NONE, DELAY, DROP
    }

    static final long BASELINE_MILLIS = 90_000;
    static final long FAULT_MILLIS = 150_000;

    final int nodes;
    final int faulty;
    final Fault fault;
    final String run;
    final Path dir;
    final Map<Integer, String> hostIds = new HashMap<>();
    final List<String> samples = new ArrayList<>();
    /** node to rows (subject, severity, state, evidence) of degraded_peer. */
    final Map<Integer, List<Object[]>> diagnoses = new HashMap<>();
    final Map<Integer, String> snitch = new HashMap<>();
    long readFailures;

    PeerReplyRecordScenario(int nodes, int faulty, Fault fault)
    {
        this.nodes = nodes;
        this.faulty = faulty;
        this.fault = fault;
        this.run = String.format(Locale.ROOT, "%dn-%s-jdk%d-%d", nodes, LocalizeString.toLowerCaseLocalized(fault.name()),
                                 Runtime.version().feature(), System.currentTimeMillis());
        this.dir = Paths.get("build", "peer-reply-record", run);
    }

    private static void config(IInstanceConfig c)
    {
        c.with(Feature.NETWORK, Feature.GOSSIP)
         .set("autonomic.enabled", true)
         .set("autonomic.dry_run", true)
         .set("autonomic.startup_grace", "1s")
         .set("autonomic.monitor_interval", "1s")
         .set("autonomic.analyze_interval", "5s");
    }

    void run() throws Throwable
    {
        Files.createDirectories(dir);
        long t0 = System.currentTimeMillis();
        try (Cluster cluster = Cluster.build(nodes).withConfig(PeerReplyRecordScenario::config).start())
        {
            log("started " + nodes + " nodes in " + (System.currentTimeMillis() - t0) / 1000 + " s");
            for (int n = 1; n <= nodes; n++)
                hostIds.put(n, cluster.get(n).callOnInstance(() -> StorageService.instance.getLocalHostId()));
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE ks.t (k int PRIMARY KEY, v int)");
            for (int k = 0; k < 3000; k++)
                cluster.coordinator(k % nodes + 1).execute("INSERT INTO ks.t (k, v) VALUES (?, ?)", ConsistencyLevel.QUORUM, k, k);
            log("3000 QUORUM writes");

            AtomicBoolean stop = new AtomicBoolean();
            Thread sampler = new Thread(() -> {
                while (!stop.get())
                {
                    long at = System.currentTimeMillis() - t0;
                    for (int n = 1; n <= nodes; n++)
                    {
                        int node = n;
                        try
                        {
                            for (String line : cluster.get(n).callOnInstance(PeerReplyRecordScenario::sample).split("\n"))
                                if (!line.isEmpty())
                                    synchronized (samples) { samples.add(at + "," + node + "," + line); }
                        }
                        catch (Throwable e)
                        {
                            log("sample of node " + node + " failed: " + e);
                        }
                    }
                    Uninterruptibles.sleepUninterruptibly(5, TimeUnit.SECONDS);
                }
            });
            sampler.setDaemon(true);
            sampler.start();

            reads(cluster, BASELINE_MILLIS, "baseline");
            if (fault == Fault.DELAY)
                cluster.filters().outbound().verbs(Verb.READ_RSP.id).from(faulty).messagesMatching((from, to, msg) -> {
                    Uninterruptibles.sleepUninterruptibly(30, TimeUnit.MILLISECONDS);
                    return false;
                }).drop();
            else if (fault == Fault.DROP)
                cluster.filters().outbound().verbs(Verb.READ_RSP.id).from(faulty).messagesMatching((from, to, msg) ->
                    ThreadLocalRandom.current().nextInt(100) < 50).drop();
            reads(cluster, FAULT_MILLIS, LocalizeString.toLowerCaseLocalized(fault.name()));
            Uninterruptibles.sleepUninterruptibly(10, TimeUnit.SECONDS); // one more sensor interval and evaluation
            stop.set(true);
            sampler.join(30_000);

            for (int n = 1; n <= nodes; n++)
            {
                diagnoses.put(n, new ArrayList<>(List.of(cluster.get(n).executeInternal(
                    "SELECT subject, severity, state, evidence, first_seen FROM system_autonomic.diagnoses WHERE type = 'degraded_peer' ALLOW FILTERING"))));
                snitch.put(n, cluster.get(n).callOnInstance(PeerReplyRecordScenario::snitchScores));
            }
            write();
        }
    }

    private void reads(Cluster cluster, long millis, String phase)
    {
        long end = System.currentTimeMillis() + millis;
        long count = 0;
        int k = 0;
        while (System.currentTimeMillis() < end)
        {
            try
            {
                cluster.coordinator(k % nodes + 1).execute("SELECT v FROM ks.t WHERE k = ?", ConsistencyLevel.QUORUM, k % 3000);
            }
            catch (Throwable e)
            {
                readFailures++;
            }
            k++;
            count++;
        }
        log(phase + ": " + count + " QUORUM reads in " + millis / 1000 + " s, failures so far " + readFailures);
    }

    // ---- in the instance ----

    /** One line per peer: peer host id, state, slowness, own ratio, peer ratio, p50, baseline, samples, age, timeouts, opinions S, H. */
    static String sample()
    {
        KnowledgeView k = AutonomicService.instance.knowledge();
        PeerLatencyRule rule = new PeerLatencyRule(DatabaseDescriptor.getAutonomicConfig().peer_latency);
        Map<Subject, PeerLatencyRule.Input> inputs = new HashMap<>();
        for (Subject peer : k.subjects(Signals.PEER_REPLY_SAMPLES))
        {
            if (latest(k, Signals.PEER_ALIVE, peer).orElse(1) <= 0 || !latest(k, Signals.PEER_REPLY_SAMPLES, peer).isPresent())
                continue;
            inputs.put(peer, new PeerLatencyRule.Input(latest(k, Signals.PEER_REPLY_P50_MICROS, peer).orElse(Double.NaN),
                                                       latest(k, Signals.PEER_REPLY_SAMPLES, peer).getAsDouble(),
                                                       latest(k, Signals.PEER_REPLY_NEWEST_AGE_MS, peer).orElse(Double.NaN),
                                                       latest(k, Signals.PEER_REPLY_BASELINE_MICROS, peer).orElse(Double.NaN),
                                                       latest(k, Signals.PEER_READ_TIMEOUTS, peer).orElse(0),
                                                       latest(k, Signals.PEER_READ_ATTEMPTS, peer).orElse(Double.NaN)));
        }
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<Subject, PeerLatencyRule.Verdict> e : rule.judge(inputs).entrySet())
        {
            PeerLatencyRule.Input in = inputs.get(e.getKey());
            PeerLatencyRule.Verdict v = e.getValue();
            sb.append(e.getKey().detail).append(',').append(v.state).append(',')
              .append(f(v.slowness)).append(',').append(f(v.ownRatio)).append(',').append(f(v.peerRatio)).append(',')
              .append(f(in.p50Micros)).append(',').append(f(in.baselineMicros)).append(',').append(f(in.samples)).append(',')
              .append(f(in.newestAgeMillis)).append(',').append(f(in.timeouts)).append(',')
              .append(f(latest(k, Signals.PEER_OPINIONS_SLOW, e.getKey()).orElse(Double.NaN))).append(',')
              .append(f(latest(k, Signals.PEER_OPINIONS_HEALTHY, e.getKey()).orElse(Double.NaN))).append(',')
              .append(f(v.excessMicros)).append(',').append(f(in.attempts)).append(',').append(f(v.timeoutMargin)).append('\n');
        }
        return sb.toString();
    }

    static String snitchScores()
    {
        NodeProximity p = DatabaseDescriptor.getNodeProximity();
        return p instanceof DynamicEndpointSnitch ? new java.util.TreeMap<>(((DynamicEndpointSnitch) p).getScoresWithPort()).toString()
                                                  : "no dynamic snitch";
    }

    private static OptionalDouble latest(KnowledgeView k, SignalId signal, Subject subject)
    {
        Series s = k.series(signal, subject, 30_000);
        return s.isEmpty() ? OptionalDouble.empty() : OptionalDouble.of(s.values[s.size() - 1]);
    }

    private static String f(double v)
    {
        return Double.isNaN(v) ? "" : String.format(Locale.ROOT, "%.3f", v);
    }

    // ---- results ----

    static final int COL_AT = 0, COL_NODE = 1, COL_PEER = 2, COL_STATE = 3, COL_SLOWNESS = 4, COL_OWN = 5, COL_VS = 6,
                     COL_P50 = 7, COL_SAMPLES = 9, COL_TIMEOUTS = 11, COL_EXCESS = 14, COL_TIMEOUT_MARGIN = 16;

    List<String[]> rows()
    {
        List<String[]> out = new ArrayList<>();
        synchronized (samples)
        {
            for (String s : samples)
                out.add(s.split(",", -1));
        }
        return out;
    }

    int node(String hostId)
    {
        for (Map.Entry<Integer, String> e : hostIds.entrySet())
            if (e.getValue().equals(hostId))
                return e.getKey();
        return -1;
    }

    /** Nodes whose degraded_peer diagnoses name {@code target}, with their confirmation and severity. */
    List<String> flags(int target)
    {
        List<String> out = new ArrayList<>();
        for (Map.Entry<Integer, List<Object[]>> e : diagnoses.entrySet())
            for (Object[] row : e.getValue())
                if (String.valueOf(row[0]).contains(hostIds.get(target)))
                {
                    @SuppressWarnings("unchecked")
                    Map<String, String> ev = (Map<String, String>) row[3];
                    out.add("n" + e.getKey() + ":" + row[1] + ":" + (ev == null ? "?" : ev.get("confirmation")));
                }
        return out;
    }

    /** Largest own and peer ratio over samples of healthy (not faulty) peers that were known, after the baseline. */
    double[] largestHealthyRatios()
    {
        double own = 0, vs = 0, slowness = 0, excess = 0;
        for (String[] r : rows())
        {
            if ((node(r[COL_PEER]) == faulty && fault != Fault.NONE) || faultyObserver(r))
                continue;
            if (r[COL_OWN].isEmpty())
                continue;
            own = Math.max(own, Double.parseDouble(r[COL_OWN]));
            vs = Math.max(vs, Double.parseDouble(r[COL_VS]));
            slowness = Math.max(slowness, Double.parseDouble(r[COL_SLOWNESS]));
            if (r.length > COL_EXCESS && !r[COL_EXCESS].isEmpty())
                excess = Math.max(excess, Double.parseDouble(r[COL_EXCESS]) / 1000);
        }
        return new double[]{ own, vs, slowness, excess };
    }

    void assertNoHealthyNodeFlagged()
    {
        for (int n = 1; n <= nodes; n++)
            if (fault == Fault.NONE || n != faulty)
                assertEquals("healthy node " + n + " flagged: " + flags(n), List.of(), flags(n));
        for (String[] r : rows())
            if ((fault == Fault.NONE || node(r[COL_PEER]) != faulty) && "SLOW".equals(r[COL_STATE]) && !faultyObserver(r))
                throw new AssertionError("node " + r[COL_NODE] + " judged healthy node " + node(r[COL_PEER]) + " slow at " + r[COL_AT] + " ms: " + String.join(",", r));
    }

    /**
     * The delay filter sleeps on the faulty node's outbound connection, so the faulty node's own requests to a peer
     * it sends delayed replies to are delayed too (head-of-line blocking; first seen in a 3-node run: node 3 judged
     * node 2 slow, own 7.9x, peers 11.7x). That is a real slow path from the faulty node, not a slow peer; its
     * verdicts are counted ({@link #faultyObserverSlowVerdicts}) and reported, and the diagnoses of every node are
     * still checked.
     */
    boolean faultyObserver(String[] r)
    {
        return fault == Fault.DELAY && Integer.parseInt(r[COL_NODE]) == faulty;
    }

    int faultyObserverSlowVerdicts()
    {
        int n = 0;
        for (String[] r : rows())
            if (faultyObserver(r) && "SLOW".equals(r[COL_STATE]))
                n++;
        return n;
    }

    /** Observer-peer pairs whose snitch score is 1.0 (the worst) at the end, for nodes other than the faulty one. */
    int stuckSnitchPairs()
    {
        int stuck = 0;
        for (Map.Entry<Integer, String> e : snitch.entrySet())
            for (String kv : e.getValue().replaceAll("[{}]", "").split(",\\s*"))
            {
                String[] p = kv.split("=");
                if (p.length == 2 && Double.parseDouble(p[1]) >= 1.0)
                {
                    boolean isFaulty = false;
                    String address = p[0].replace("/", "");
                    for (int n = 1; n <= nodes; n++)
                        if (n == faulty && address.startsWith("127.0.0." + n + ":"))
                            isFaulty = true;
                    boolean self = address.startsWith("127.0.0." + e.getKey() + ":");
                    if (!isFaulty && !self)
                        stuck++;
                }
            }
        return stuck;
    }

    private void write() throws IOException
    {
        List<String> csv = new ArrayList<>();
        csv.add("at_ms,observer,peer,state,slowness,own_ratio,peer_ratio,p50_us,baseline_us,samples,newest_age_ms,timeouts,opinions_slow,opinions_healthy,excess_us,attempts,timeout_margin");
        synchronized (samples) { csv.addAll(samples); }
        Files.write(dir.resolve("samples.csv"), csv, StandardCharsets.UTF_8);
        List<String> summary = new ArrayList<>();
        summary.add("run " + run + ", read failures " + readFailures);
        summary.add("host ids " + hostIds);
        for (int n = 1; n <= nodes; n++)
            summary.add("flags of n" + n + ": " + flags(n));
        double[] h = largestHealthyRatios();
        summary.add(String.format(Locale.ROOT, "largest healthy own_ratio %.3f, peer_ratio %.3f, slowness %.3f, excess_ms %.3f", h[0], h[1], h[2], h[3]));
        summary.add("stuck snitch pairs (not self, not faulty) " + stuckSnitchPairs());
        summary.add("slow verdicts by the faulty observer (its own delayed outbound path) " + faultyObserverSlowVerdicts());
        summary.add("faulty-peer window samples, max per observer " + faultySamplesByObserver());
        for (int n = 1; n <= nodes; n++)
            summary.add("snitch at n" + n + ": " + snitch.get(n));
        Files.write(dir.resolve("summary.txt"), summary, StandardCharsets.UTF_8);
        for (String s : summary)
            log(s);
    }

    void log(String s)
    {
        System.out.println("PEER_REPLY_RECORD " + run + " " + s);
    }

    /** Faulty-peer rows: observer to the largest window sample count seen during the fault phase. */
    Map<Integer, Integer> faultySamplesByObserver()
    {
        Map<Integer, Integer> out = new HashMap<>();
        for (String[] r : rows())
            if (node(r[COL_PEER]) == faulty && !r[COL_SAMPLES].isEmpty())
                out.merge(Integer.parseInt(r[COL_NODE]), (int) Double.parseDouble(r[COL_SAMPLES]), Math::max);
        return out;
    }

    static void check(boolean condition, String message)
    {
        assertTrue(message, condition);
    }

    static String self()
    {
        return FBUtilities.getBroadcastAddressAndPort().toString();
    }
}
