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
package org.apache.cassandra.autonomic.execute;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;

import org.apache.cassandra.autonomic.knowledge.KnowledgeView;
import org.apache.cassandra.autonomic.model.Action;
import org.apache.cassandra.autonomic.model.ActionScope;
import org.apache.cassandra.autonomic.model.Verdict;

/**
 * Execute. The verify/rollback contract is overview 7.3. {@code apply}, {@code verify}, {@code rollback} and
 * {@code overridden} are called on the actuator thread only; {@code validate}, {@code blastRadius} and {@code knobs}
 * are called by the SafetyGovernor on the control thread (or a JMX thread for an operator approval) and must be
 * cheap, side-effect free and thread-safe.
 */
public interface Actuator
{
    String name();

    ActionScope scope();

    boolean reversible();

    /** Cheap precondition check; no side effects. Returns a rejection reason, or empty if valid. */
    Optional<String> validate(Action action, KnowledgeView knowledge);

    /**
     * Governor check {@code BLAST_RADIUS}: returns a rejection detail if the action steps a knob by more than
     * {@code maxStepFraction} of its current value or leaves its envelope; empty if acceptable.
     */
    default Optional<String> blastRadius(Action action, KnowledgeView knowledge, double maxStepFraction)
    {
        return Optional.empty();
    }

    /**
     * Names of the knobs the action changes, for governor check {@code CONFLICT} between different actuators. Actions
     * with the same {@code dedupeKey} always conflict, so most actuators need not override this.
     */
    default Collection<String> knobs(Action action)
    {
        return Collections.emptyList();
    }

    /**
     * True if the action continues work that an earlier action committed and left unfinished (FC5), such as the
     * cleanup of a partition split stopped past its commit point. It makes no new change, so it is exempt from the
     * governor's {@code COOLDOWN} (which the earlier action's outcome set on the same dedupe key) and from rule 10 of
     * overview 7.3, and its claim from the ledger's cooldown; a new action on the same target is not. Cheap, side-effect
     * free and thread-safe, like {@link #validate}.
     */
    default boolean continuation(Action action)
    {
        return false;
    }

    /**
     * True if the action is never approved automatically: the governor holds it for an operator's {@code approve}
     * whatever the approval mode of its scope is (T6.17g: an unsplit). Cheap, side-effect free and thread-safe.
     */
    default boolean requiresManualApproval(Action action)
    {
        return false;
    }

    /**
     * Makes the change. Must return what rollback needs. Must be idempotent for a given action id. If it can throw
     * after changing something it must have called {@link ActionContext#recordUndo} first.
     */
    Applied apply(Action action, ActionContext ctx) throws Exception;

    /** Verdict after the observation window; rule 6 of overview 7.3 by default. */
    default Verdict verify(Action action, Applied applied, Map<String, Double> baseline, KnowledgeView knowledge)
    {
        return MetricVerifier.compare(action.verify, baseline, knowledge);
    }

    /** Restores the state captured in applied. Must be idempotent. Must not throw for "already restored". */
    void rollback(Action action, Applied applied, ActionContext ctx) throws Exception;

    /** True if the live value is no longer what apply set, i.e. an operator changed it. */
    boolean overridden(Action action, Applied applied);
}
