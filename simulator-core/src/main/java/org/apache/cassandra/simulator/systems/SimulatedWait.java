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

package org.apache.cassandra.simulator.systems;

import org.apache.cassandra.simulator.systems.InterceptedWait.InterceptedConditionWait;
import org.apache.cassandra.simulator.systems.InterceptedWait.Kind;
import org.apache.cassandra.simulator.utils.concurrent.Condition;

import static org.apache.cassandra.simulator.systems.InterceptorOfGlobalMethods.Global.captureWaitSite;
import static org.apache.cassandra.simulator.systems.InterceptorOfGlobalMethods.Global.ifIntercepted;

/**
 * Generic integration helper for simulation-aware concurrency primitive implementations.
 *
 * Encapsulates the three-step wait-registration protocol:
 *   1. Check whether the current thread is under simulation ({@link InterceptorOfGlobalMethods.Global#ifIntercepted()}).
 *   2. Create an {@link InterceptedConditionWait} that pairs the wait with its wakeup condition.
 *   3. Register the wait with the scheduler ({@link InterceptibleThread#interceptWait}).
 *
 * Returns {@code null} when not under simulation - callers should fall back to their
 * non-simulated blocking path.
 *
 * <h3>Usage in a blocking method</h3>
 * <pre>{@code
 *   public void await() throws InterruptedException {
 *       InterceptedConditionWait w = SimulatedWait.begin(Kind.UNBOUNDED_WAIT, 0, inner);
 *       if (w == null) { inner.await(); return; }   // non-simulator path
 *       w.await();                                    // simulator path
 *   }
 * }</pre>
 *
 * <h3>Usage in a signalling method</h3>
 * <pre>{@code
 *   public void signal() {
 *       inner.signal();                                                       // always
 *       if (pending != null) pending.interceptWakeup(SIGNAL, Thread.currentThread()); // simulator
 *   }
 * }</pre>
 */
public final class SimulatedWait
{
    private SimulatedWait() {}

    /**
     * Registers a wait with the simulator scheduler.
     *
     * @param kind      the kind of wait (e.g. {@link Kind#UNBOUNDED_WAIT}, {@link Kind#WAIT_UNTIL})
     * @param waitNanos deadline in global nanos for timed waits; {@code 0} for unbounded waits
     * @param propagate the underlying condition the waiting thread blocks on; signalled by the
     *                  scheduler when the wait is triggered
     * @return the registered wait, or {@code null} if not under simulation
     */
    public static InterceptedConditionWait begin(Kind kind, long waitNanos, Condition propagate)
    {
        InterceptibleThread thread = ifIntercepted();
        if (thread == null)
            return null;

        InterceptedConditionWait wait = new InterceptedConditionWait(kind, waitNanos, thread,
                                                                     captureWaitSite(thread), propagate);
        thread.interceptWait(wait);
        return wait;
    }
}
