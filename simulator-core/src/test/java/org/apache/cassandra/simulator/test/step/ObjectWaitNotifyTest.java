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
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies capture and wakeup ordering for Object wait and notify operations.
 */
public class ObjectWaitNotifyTest extends StepApiTestSupport
{
    private static Simulator instrumentedSimulator(long seed, float monitorDelayChance)
    {
        Simulator sim = new Simulator(seed, monitorDelayChance, "org/apache/cassandra/simulator/test/");
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    @Test
    void objectWaitNotify_waiterSuspendsAndResumesViaNotify()
    {
        try (Simulator sim = instrumentedSimulator(42L, 1.0f);
             Session session = sim.byStep((SerializableRunnable) () ->
        {
            Object lock = new Object();
            boolean[] notified = { false };
            var done = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                synchronized (lock)
                {
                    while (!notified[0])
                    {
                        try { lock.wait(); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    }
                    SharedTestState.eventCount.incrementAndGet();
                }
                done.decrement();
            }, "waiter").start();

            new Thread(() -> {
                synchronized (lock)
                {
                    notified[0] = true;
                    lock.notify();
                    SharedTestState.threadRan.incrementAndGet();
                }
                done.decrement();
            }, "notifier").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }))
        {
            session.enableDebug();
            assertEquals(0, SharedTestState.threadRan.get(),  "notifier has not run yet");
            assertEquals(0, SharedTestState.eventCount.get(), "waiter has not resumed yet");

            assertTrue(session.stepUntil(ObservableAction.Kind.WAIT_CAPTURED).isPresent());
            assertEquals(0, SharedTestState.eventCount.get(), "waiter is suspended at wait()");

            assertTrue(session.stepUntil(ObservableAction.Kind.NOTIFY_CAPTURED).isPresent());
            assertEquals(1, SharedTestState.threadRan.get(), "notifier ran");
            assertEquals(0, SharedTestState.eventCount.get(), "notify captured before waiter resumes");

            assertTrue(session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).isPresent());
            assertEquals(1, SharedTestState.eventCount.get(), "waiter resumed after notify wakeup fired");
        }
    }
}
