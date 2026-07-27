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
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that thread start is scheduler-controlled rather than executed inline.
 */
public class ThreadStartTest extends StepApiTestSupport
{
    private static Simulator instrumentedSimulator(long seed)
    {
        Simulator sim = new Simulator(seed, "org/apache/cassandra/simulator/test/");
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    @Test
    void threadStart_workerBodyRunsInSeparateStep()
    {
        try (Simulator sim = StepApiTestSupport.simulator(42L);
             Session session = sim.byStep((SerializableRunnable) () ->
                 new Thread(() -> SharedTestState.threadRan.incrementAndGet(), "worker").start())
                                  .enableDebug())
        {
            assertEquals(0, SharedTestState.threadRan.get(), "nothing has run yet");

            ObservableAction started = session.stepUntil(ObservableAction.Kind.THREAD_STARTED).orElseThrow();
            assertEquals("worker", started.targetThreadName());
            assertEquals(0, SharedTestState.threadRan.get(), "worker queued but not yet run");

            session.runToEnd();
            assertEquals(1, SharedTestState.threadRan.get(), "worker completed");
            assertFalse(session.hasNext(), "no more actions");
        }
    }

    @Test
    void threadStart_withLatch_nothingHappensWithoutStep()
    {
        try (Simulator sim = instrumentedSimulator(42L);
             Session session = sim.byStep((SerializableRunnable) () -> {
            var done = CassandraCountDownLatch.newCountDownLatch(1);

            new Thread(() -> {
                SharedTestState.threadRan.incrementAndGet();
                done.decrement();
            }, "child").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            SharedTestState.eventCount.incrementAndGet();
        }).enableDebug())
        {
            assertEquals(0, SharedTestState.threadRan.get(),  "child has not run");
            assertEquals(0, SharedTestState.eventCount.get(), "main has not resumed");

            assertTrue(session.stepThrough(1));
            var startupActions = session.drainObservedActions();
            ObservableAction started = startupActions.stream()
                                                     .filter(action -> action.kind() == ObservableAction.Kind.THREAD_STARTED)
                                                     .findFirst()
                                                     .orElseThrow();
            assertEquals("child", started.targetThreadName());
            assertFalse(started.threadName().isEmpty(), "emitting thread name is captured");
            assertTrue(startupActions.stream().anyMatch(action -> InstrumentedCassandraCountDownLatch.AWAIT.equals(action.name())));
            assertEquals(0, SharedTestState.threadRan.get(),  "child is queued but has not run");
            assertEquals(0, SharedTestState.eventCount.get(), "main is suspended at done.await()");

            assertTrue(session.stepUntil(InstrumentedCassandraCountDownLatch.DECREMENT).isPresent());
            assertEquals(1, SharedTestState.threadRan.get(),  "child ran and decremented done");
            assertEquals(0, SharedTestState.eventCount.get(), "main wakeup is queued but has not fired");

            assertTrue(session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).isPresent());
            assertEquals(1, SharedTestState.eventCount.get(), "main resumed after the wakeup fired");
            assertFalse(session.hasNext(), "no phantom actions remain");
        }
    }
}
