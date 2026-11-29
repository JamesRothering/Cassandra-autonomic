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

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.locator.NodeProximity;
import org.apache.cassandra.net.Verb;

import static org.junit.Assert.assertTrue;

/**
 * Spike: can this machine run an in-JVM cluster large enough to test peer detection (6 or 9 nodes)? Starts the
 * cluster, writes and reads at QUORUM, delays one node's read responses, and prints start-up time, memory and the
 * dynamic snitch scores seen by node 1.
 * <p>
 * The snitch clears its samples every 30 s here instead of every 10 min: with the default, a peer whose only sample is
 * a slow reply during start-up scores 1.0 and is then never read from, so the sample is never replaced
 * ({@code docs/spike/snitch-node2.md}).
 */
public class ClusterSizeFeasibilityTest extends TestBaseImpl
{
    private static final int NODES = 9;
    private static final int SLOW = 7;

    @Test
    public void startWriteReadAndSeeASlowPeer() throws Throwable
    {
        int nodes = NODES;
        long t0 = System.nanoTime();
        try (Cluster cluster = Cluster.build(nodes).withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                                                                  .set("dynamic_snitch_reset_interval", "30s")).start())
        {
            report("started " + nodes + " nodes", t0);
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE ks.t (k int PRIMARY KEY, v int)");
            long t1 = System.nanoTime();
            for (int k = 0; k < 3000; k++)
                cluster.coordinator(1).execute("INSERT INTO ks.t (k, v) VALUES (?, ?)", ConsistencyLevel.QUORUM, k, k);
            report("3000 QUORUM writes", t1);

            for (int k = 0; k < 3000; k++)
                cluster.coordinator(1).execute("SELECT v FROM ks.t WHERE k = ?", ConsistencyLevel.QUORUM, k);
            System.out.println("FEASIBILITY snitch scores at node 1 before any delay: " + scores(cluster));

            cluster.filters().outbound().verbs(Verb.READ_RSP.id).from(SLOW).messagesMatching((from, to, msg) -> {
                Uninterruptibles.sleepUninterruptibly(30, TimeUnit.MILLISECONDS);
                return false;
            }).drop();
            long t2 = System.nanoTime();
            for (int round = 0; round < 3; round++)
                for (int k = 0; k < 3000; k++)
                    cluster.coordinator(1).execute("SELECT v FROM ks.t WHERE k = ?", ConsistencyLevel.QUORUM, k);
            report("9000 QUORUM reads, node " + SLOW + " delayed 30 ms", t2);

            String scores = scores(cluster);
            System.out.println("FEASIBILITY snitch scores at node 1 after the delayed reads: " + scores);
            String slowAddress = cluster.get(SLOW).broadcastAddress().getAddress().getHostAddress();
            assertTrue("node " + SLOW + " should have the worst score: " + scores, worstIs(scores, slowAddress));
        }
    }

    private static String scores(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> {
            NodeProximity p = DatabaseDescriptor.getNodeProximity();
            return p instanceof DynamicEndpointSnitch ? new java.util.TreeMap<>(((DynamicEndpointSnitch) p).getScoresWithPort()).toString() : "no dynamic snitch";
        });
    }

    private static boolean worstIs(String scores, String address)
    {
        String worst = null;
        double max = -1;
        for (String e : scores.replaceAll("[{}]", "").split(",\\s*"))
        {
            String[] kv = e.split("=");
            if (kv.length == 2 && Double.parseDouble(kv[1]) > max)
            {
                max = Double.parseDouble(kv[1]);
                worst = kv[0];
            }
        }
        return worst != null && worst.contains(address);
    }

    private static void report(String what, long since) throws Exception
    {
        Runtime rt = Runtime.getRuntime();
        long heapMb = (rt.totalMemory() - rt.freeMemory()) >> 20;
        String rss = "?";
        String hwm = "?";
        for (String line : Files.readAllLines(Paths.get("/proc/self/status")))
        {
            if (line.startsWith("VmRSS:"))
                rss = line.substring(6).trim();
            if (line.startsWith("VmHWM:"))
                hwm = line.substring(6).trim();
        }
        System.out.println(String.format("FEASIBILITY %s: %.1f s; heap used %d MB; RSS %s; RSS high-water %s; threads %d",
                                         what, (System.nanoTime() - since) / 1e9, heapMb, rss, hwm,
                                         ManagementFactory.getThreadMXBean().getThreadCount()));
    }
}
