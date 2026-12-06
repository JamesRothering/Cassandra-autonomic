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
package org.apache.cassandra.autonomic.knowledge;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.OptionalDouble;
import java.util.function.LongFunction;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import org.apache.cassandra.autonomic.coord.ClusterLedger;
import org.apache.cassandra.autonomic.model.ActionRecord;
import org.apache.cassandra.autonomic.model.Diagnosis;
import org.apache.cassandra.autonomic.model.SignalId;
import org.apache.cassandra.autonomic.model.Subject;

/** {@link KnowledgeView} over an {@link ObservationStore}; active diagnoses are held in memory. */
public class InMemoryKnowledgeView implements KnowledgeView
{
    private final ObservationStore store;
    private final LongSupplier clock;
    private volatile List<Diagnosis> activeDiagnoses = Collections.emptyList();
    private volatile LongFunction<Collection<ActionRecord>> actionSource = lookback -> Collections.emptyList();
    private volatile Supplier<ClusterLedger> ledgerSource = () -> ClusterLedger.EMPTY;

    public InMemoryKnowledgeView(ObservationStore store, LongSupplier clock)
    {
        this.store = store;
        this.clock = clock;
    }

    public ObservationStore store()
    {
        return store;
    }

    /** Replaces the active set; the list is copied. */
    public void setActiveDiagnoses(Collection<Diagnosis> diagnoses)
    {
        activeDiagnoses = List.copyOf(diagnoses);
    }

    /** Source of {@link #recentActions}: the executor's in-memory records, by lookback in milliseconds. */
    public void setActionSource(LongFunction<Collection<ActionRecord>> source)
    {
        actionSource = source;
    }

    @Override
    public OptionalDouble latest(SignalId signal, Subject subject)
    {
        return store.latest(signal, subject);
    }

    @Override
    public Series series(SignalId signal, Subject subject, long lookbackMillis)
    {
        return store.series(signal, subject, nowMillis() - lookbackMillis);
    }

    @Override
    public Collection<Subject> subjects(SignalId signal)
    {
        return store.subjects(signal);
    }

    @Override
    public Collection<Diagnosis> activeDiagnoses()
    {
        return activeDiagnoses;
    }

    @Override
    public Collection<ActionRecord> recentActions(long lookbackMillis)
    {
        return actionSource.apply(lookbackMillis);
    }

    /** Source of {@link #ledger}: the ledger in the cluster metadata of this node. */
    public void setLedgerSource(Supplier<ClusterLedger> source)
    {
        ledgerSource = source;
    }

    @Override
    public ClusterLedger ledger()
    {
        return ledgerSource.get();
    }

    @Override
    public long nowMillis()
    {
        return clock.getAsLong();
    }
}
