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

/** Timeouts on 3 nodes: 50% of node 3's read replies dropped; timeouts are counted apart from reply times, and no healthy node is flagged. See {@link PeerReplyRecordScenario}. */
public class PeerReplyRecordTimeoutTest extends TestBaseImpl
{
    @Test
    public void run() throws Throwable
    {
        PeerReplyRecordScenario s = new PeerReplyRecordScenario(3, 3, PeerReplyRecordScenario.Fault.DROP);
        s.run();
        s.assertNoHealthyNodeFlagged();
        long withTimeouts = s.rows().stream().filter(r -> s.node(r[PeerReplyRecordScenario.COL_PEER]) == 3 && !r[PeerReplyRecordScenario.COL_TIMEOUTS].isEmpty()
                                                         && Double.parseDouble(r[PeerReplyRecordScenario.COL_TIMEOUTS]) > 0).count();
        check(withTimeouts > 0, "no observer counted a timeout of node 3");
        long reachedMinTimeouts = s.rows().stream().filter(r -> s.node(r[PeerReplyRecordScenario.COL_PEER]) == 3 && !r[PeerReplyRecordScenario.COL_TIMEOUTS].isEmpty()
                                                              && Double.parseDouble(r[PeerReplyRecordScenario.COL_TIMEOUTS]) >= 3).count();
        s.log("samples of node 3 with at least min_timeouts (3) timeouts: " + reachedMinTimeouts + "; slow by timeouts: "
              + s.rows().stream().filter(r -> s.node(r[PeerReplyRecordScenario.COL_PEER]) == 3 && r.length > PeerReplyRecordScenario.COL_TIMEOUT_MARGIN
                                              && !r[PeerReplyRecordScenario.COL_TIMEOUT_MARGIN].isEmpty()
                                              && Double.parseDouble(r[PeerReplyRecordScenario.COL_TIMEOUT_MARGIN]) >= 1).count()
              + "; flags of node 3: " + s.flags(3));
        check(reachedMinTimeouts > 0, "no observer reached min_timeouts for node 3");
        check(s.rows().stream().noneMatch(r -> s.node(r[PeerReplyRecordScenario.COL_PEER]) != 3 && !r[PeerReplyRecordScenario.COL_TIMEOUTS].isEmpty()
                                               && Double.parseDouble(r[PeerReplyRecordScenario.COL_TIMEOUTS]) > 0), "a healthy peer has timeouts");
    }
}
