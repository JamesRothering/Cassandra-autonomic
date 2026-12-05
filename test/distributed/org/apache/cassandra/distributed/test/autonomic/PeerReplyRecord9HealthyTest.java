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

/** Healthy control on 9 nodes, default snitch reset: no degraded_peer anywhere, ever, although the snitch has stuck peers. See {@link PeerReplyRecordScenario}. */
public class PeerReplyRecord9HealthyTest extends TestBaseImpl
{
    @Test
    public void run() throws Throwable
    {
        PeerReplyRecordScenario s = new PeerReplyRecordScenario(9, 0, PeerReplyRecordScenario.Fault.NONE);
        s.run();
        s.assertNoHealthyNodeFlagged();
    }
}
