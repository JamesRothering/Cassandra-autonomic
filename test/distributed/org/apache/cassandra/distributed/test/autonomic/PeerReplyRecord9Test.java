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

import org.junit.Test;

import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.test.autonomic.PeerReplyRecordScenario.check;

/** FM-CLU-02 on 9 nodes: node 7 delayed 30 ms; it is flagged and confirmed by at least one node, no healthy node is flagged, ever, and the run reproduces the stuck snitch peers that raised the old false positive. See {@link PeerReplyRecordScenario}. */
public class PeerReplyRecord9Test extends TestBaseImpl
{
    @Test
    public void run() throws Throwable
    {
        PeerReplyRecordScenario s = new PeerReplyRecordScenario(9, 7, PeerReplyRecordScenario.Fault.DELAY);
        s.run();
        s.assertNoHealthyNodeFlagged();
        check(!s.flags(7).isEmpty(), "node 7 was not flagged by any node; samples per observer " + s.faultySamplesByObserver());
        check(s.flags(7).stream().anyMatch(f -> f.endsWith(":confirmed")), "node 7 was never confirmed: " + s.flags(7));
        check(s.stuckSnitchPairs() >= 1, "no stuck snitch peer: the run does not reproduce the old false positive");
    }
}
