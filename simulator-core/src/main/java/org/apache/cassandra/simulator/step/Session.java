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

/**
 * A handle to a simulation that has been set up but not yet executed.
 *
 * <p>Call {@link #step()} to advance one scheduler action at a time, allowing
 * fine-grained assertions between actions.  Call {@link #close()} (or use a
 * try-with-resources block) to drain any remaining actions and then stop the
 * simulator, releasing all resources.
 *
 * <p>State that must be observed between steps should be stored in static fields
 * of a class that is loaded by the shared (system) classloader - for example
 * {@link org.apache.cassandra.simulator.context.SharedTestState}.  Because those
 * classes are shared across the instance classloader boundary, writes from inside
 * the simulation are immediately visible to the outer test thread.
 */
public interface Session extends AutoCloseable {
    /**
     * Run exactly one scheduler action.
     *
     * @return {@code true} if an action was executed; {@code false} if the
     * simulation has no more runnable actions (same as {@code !hasNext()}).
     * @throws AssertionError or other unchecked throwable if a simulated thread
     *                        threw an uncaught exception during this step.
     */
    boolean step();

    /**
     * Returns {@code true} if there are actions remaining to be executed.
     */
    boolean hasNext();

    /**
     * Drains all remaining actions, then stops the simulator.
     * Safe to call even if the schedule is already exhausted.
     */
    @Override
    void close();
}
