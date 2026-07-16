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

package org.apache.cassandra.simulator.step;

import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;

/**
 * Controls a simulation that has been created but not yet run.
 *
 * {@link #step()} executes one scheduler action. Debug capture exposes lower-level
 * runtime facts, such as interception and wakeup delivery, without changing that
 * stepping behavior.
 *
 * Tests that inspect state between actions must put that state in a class shared
 * across the simulation classloader boundary, such as
 * {@link org.apache.cassandra.simulator.context.SharedTestState}.
 *
 * Closing a session executes any remaining actions and releases the simulator.
 */
public interface Session extends AutoCloseable {
    /**
     * Execute one scheduler action.
     *
     * @return true if an action ran, or false if the schedule was already exhausted
     * @throws AssertionError if a simulated thread failed with an assertion error
     * @throws RuntimeException if a simulated thread failed with another unchecked exception
     */
    boolean step();

    /**
     * Enable capture of runtime debug actions.
     *
     * @return this session
     */
    Session enableDebug();

    /**
     * Stop capturing runtime debug actions. Already captured actions remain available.
     *
     * @return this session
     */
    Session disableDebug();

    /**
     * Step until a captured action matches the supplied predicate.
     * Debug capture must be enabled before calling this method.
     *
     * @return true on a match, or false if the schedule was exhausted first
     */
    boolean stepUntil(Predicate<ObservableAction> predicate);

    /**
     * Step until an action of the supplied kind is captured.
     * Debug capture must be enabled before calling this method.
     *
     * @return the matched action, or empty if the schedule was exhausted first
     */
    default Optional<ObservableAction> stepUntil(ObservableAction.Kind kind)
    {
        ObservableAction[] matched = new ObservableAction[1];
        boolean found = stepUntil(action -> {
            if (action.kind() != kind)
                return false;
            matched[0] = action;
            return true;
        });
        return found ? Optional.of(matched[0]) : Optional.empty();
    }

    /** Step until a custom action with the supplied stable name is captured. */
    default Optional<ObservableAction> stepUntil(String name)
    {
        ObservableAction[] matched = new ObservableAction[1];
        boolean found = stepUntil(action -> {
            if (action.kind() != ObservableAction.Kind.CUSTOM || !name.equals(action.name()))
                return false;
            matched[0] = action;
            return true;
        });
        return found ? Optional.of(matched[0]) : Optional.empty();
    }

    /**
     * Execute at most the requested number of scheduler actions.
     *
     * @return true if all requested actions ran, or false if the schedule ended first
     * @throws IllegalArgumentException if steps is negative
     */
    boolean stepThrough(int steps);

    /**
     * Execute scheduler actions until the schedule is exhausted.
     *
     * @return this session
     */
    Session runToEnd();

    /** Return the most recently captured action. */
    Optional<ObservableAction> lastAction();

    /**
     * Return captured actions that have not been drained before, in capture order.
     * The returned actions are marked as drained.
     */
    List<ObservableAction> drainObservedActions();

    /** Return true when at least one scheduler action remains. */
    boolean hasNext();

    /**
     * Execute all remaining actions and release the simulator.
     * Calling this on an exhausted session is safe.
     */
    @Override
    void close();
}
