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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.apache.cassandra.autonomic.analyze.Detector;
import org.apache.cassandra.autonomic.analyze.ThresholdDetector;
import org.apache.cassandra.autonomic.config.AutonomicConfig;
import org.apache.cassandra.autonomic.model.Subject;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;

/** The built-in detectors, built from {@code autonomic.detectors}; a detector is on unless its {@code enabled} is false. */
public final class Detectors
{
    private Detectors()
    {
    }

    public static List<Detector> build(AutonomicConfig config)
    {
        List<Detector> out = new ArrayList<>();
        // one learned SLO, shared by the two detectors that judge latency against it; built (and its settings
        // validated) only if one of them is enabled
        ThresholdDetector.Settings latency = LatencySloBreachDetector.settings(options(config, LatencySloBreachDetector.NAME));
        LatencySlo slo = enabled(config, LatencySloBreachDetector.NAME) || enabled(config, DegradedSelfDetector.NAME)
                         ? new LatencySlo(LatencySlo.Settings.fromConfig(config, latency.maxSubjects, latency.raise, latency.clear), Detectors::tableId)
                         : null;
        if (enabled(config, HotPartitionDetector.NAME))
            out.add(HotPartitionDetector.fromConfig(options(config, HotPartitionDetector.NAME)));
        if (enabled(config, LatencySloBreachDetector.NAME))
            out.add(new LatencySloBreachDetector(latency, slo));
        if (enabled(config, TombstoneOverloadDetector.NAME))
            out.add(TombstoneOverloadDetector.fromConfig(options(config, TombstoneOverloadDetector.NAME)));
        if (enabled(config, CompactionBacklogDetector.NAME))
            out.add(CompactionBacklogDetector.fromConfig(options(config, CompactionBacklogDetector.NAME)));
        if (enabled(config, DiskPressureDetector.NAME))
            out.add(DiskPressureDetector.fromConfig(options(config, DiskPressureDetector.NAME)));
        if (enabled(config, GcPressureDetector.NAME))
            out.add(GcPressureDetector.fromConfig(options(config, GcPressureDetector.NAME)));
        if (enabled(config, CacheMissPressureDetector.NAME))
            out.add(CacheMissPressureDetector.fromConfig(options(config, CacheMissPressureDetector.NAME)));
        if (enabled(config, PoolSaturationDetector.NAME))
            out.add(PoolSaturationDetector.fromConfig(options(config, PoolSaturationDetector.NAME)));
        if (enabled(config, NodeImbalanceDetector.NAME))
            out.add(NodeImbalanceDetector.fromConfig(options(config, NodeImbalanceDetector.NAME)));
        if (enabled(config, DegradedPeerDetector.NAME))
            out.add(DegradedPeerDetector.fromConfig(options(config, DegradedPeerDetector.NAME), config.peer_latency));
        if (enabled(config, DegradedSelfDetector.NAME))
            out.add(DegradedSelfDetector.fromConfig(options(config, DegradedSelfDetector.NAME), slo, config.peer_latency));
        if (enabled(config, RepairOverdueDetector.NAME))
            out.add(RepairOverdueDetector.fromConfig(options(config, RepairOverdueDetector.NAME)));
        return out;
    }

    /** The id of the table a subject names, from the schema; null if there is none. */
    private static String tableId(Subject subject)
    {
        TableMetadata t = Schema.instance.getTableMetadata(subject.keyspace, subject.table);
        return t == null ? null : t.id.toString();
    }

    public static boolean enabled(AutonomicConfig config, String name)
    {
        Object enabled = options(config, name).get("enabled");
        return enabled == null || Boolean.parseBoolean(enabled.toString());
    }

    private static Map<String, Object> options(AutonomicConfig config, String name)
    {
        Map<String, Object> o = config.detectors == null ? null : config.detectors.get(name);
        return o == null ? Collections.emptyMap() : o;
    }
}
