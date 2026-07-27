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

package org.apache.cassandra.simulator.test.step;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.testutils.SharedTestState;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.step.Session;
import org.apache.cassandra.simulator.systems.InstrumentedCassandraCountDownLatch;
import org.apache.cassandra.simulator.systems.InterceptorOfSystemMethods.Global;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that a guaranteed nemesis action yields to other runnable work.
 */
public class NemesisYieldTest extends StepApiTestSupport
{
    private static Simulator instrumentedSimulator(long seed)
    {
        Simulator sim = new Simulator(seed, "org/apache/cassandra/simulator/test/");
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    @Test
    void nemesis_yieldsCallerAllowingOtherThreadToRun()
    {
        try (Simulator sim = instrumentedSimulator(42L);
             Session session = sim.byStep((SerializableRunnable) () ->
        {
            var done = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                Global.nemesis(1.0f);
                SharedTestState.threadRan.incrementAndGet();
                done.decrement();
            }, "A").start();

            new Thread(() -> {
                SharedTestState.eventCount.incrementAndGet();
                done.decrement();
            }, "B").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }).enableDebug())
        {
            ObservableAction nemesis = session.stepUntil(ObservableAction.Kind.NEMESIS_CAPTURED).orElseThrow();
            assertTrue(nemesis.threadName().contains("A"));
            assertEquals(0, SharedTestState.threadRan.get(),  "A is suspended at nemesis");
            assertEquals(0, SharedTestState.eventCount.get(), "B has not run yet");

            ObservableAction otherThread = session.stepUntil(InstrumentedCassandraCountDownLatch.DECREMENT).orElseThrow();
            assertTrue(otherThread.threadName().contains("B"));
            assertEquals(1, SharedTestState.eventCount.get(), "B ran while A was suspended at nemesis");
            assertEquals(0, SharedTestState.threadRan.get(),  "A has not resumed");

            ObservableAction resumed = session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).orElseThrow();
            assertEquals(Long.valueOf(nemesis.threadId()), resumed.targetThreadId());
            assertEquals(1, SharedTestState.threadRan.get(), "A resumed after the nemesis wakeup");
        }
    }
}
