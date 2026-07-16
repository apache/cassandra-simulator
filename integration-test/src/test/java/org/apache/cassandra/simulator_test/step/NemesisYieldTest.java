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

package org.apache.cassandra.simulator_test.step;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.SharedTestState;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.step.Session;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that a guaranteed nemesis action yields to other runnable work.
 */
public class NemesisYieldTest extends StepApiTestSupport
{
    @Test
    void nemesis_yieldsCallerAllowingOtherThreadToRun()
    {
        try (Simulator sim = simulator(42L);
             Session session = sim.byStep((SerializableRunnable) () ->
        {
            var done = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                org.apache.cassandra.simulator.systems.InterceptorOfSystemMethods.Global.nemesis(1.0f);
                SharedTestState.threadRan.incrementAndGet();
                done.decrement();
            }, "A").start();

            new Thread(() -> {
                SharedTestState.eventCount.incrementAndGet();
                done.decrement();
            }, "B").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }))
        {
            assertEquals(0, SharedTestState.threadRan.get(),  "A has not run yet");
            assertEquals(0, SharedTestState.eventCount.get(), "B has not run yet");

            assertTrue(session.stepThrough(1));
            assertEquals(0, SharedTestState.threadRan.get(),  "A queued, not run");
            assertEquals(0, SharedTestState.eventCount.get(), "B queued, not run");

            assertTrue(session.stepThrough(1));
            assertEquals(0, SharedTestState.threadRan.get(),  "A suspended at nemesis, not yet past it");

            assertTrue(session.stepThrough(1));
            assertEquals(1, SharedTestState.eventCount.get(), "B ran while A was suspended at nemesis");
            assertEquals(0, SharedTestState.threadRan.get(),  "A not yet resumed");

            assertTrue(session.stepThrough(1));
            assertEquals(1, SharedTestState.threadRan.get(),  "A resumed and completed");
        }
    }
}
