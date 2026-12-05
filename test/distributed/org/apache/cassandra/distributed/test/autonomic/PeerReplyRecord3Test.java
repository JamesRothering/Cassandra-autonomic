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

/** FM-CLU-02 on 3 nodes (G-3): node 3's read replies delayed 30 ms; it is flagged, and no healthy node is, ever. See {@link PeerReplyRecordScenario}. */
public class PeerReplyRecord3Test extends TestBaseImpl
{
    @Test
    public void run() throws Throwable
    {
        PeerReplyRecordScenario s = new PeerReplyRecordScenario(3, 3, PeerReplyRecordScenario.Fault.DELAY);
        s.run();
        s.assertNoHealthyNodeFlagged();
        check(!s.flags(3).isEmpty(), "node 3 was not flagged by any node; samples of node 3 per observer " + s.faultySamplesByObserver());
    }
}
