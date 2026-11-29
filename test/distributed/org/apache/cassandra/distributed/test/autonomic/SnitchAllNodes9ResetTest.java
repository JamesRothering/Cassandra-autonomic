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

/** Round 2, experiment R2 with the snitch samples cleared every 30 s: 9 nodes, every node instrumented and coordinating. */
public class SnitchAllNodes9ResetTest extends SnitchAllNodesInvestigation
{
    @Test
    public void trace() throws Throwable
    {
        run("r2-9nodes-reset30s", 9, 7, c -> c.set("dynamic_snitch_reset_interval", "30s"));
    }
}
