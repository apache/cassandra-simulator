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
 * Verifies that Thread.sleep yields through the scheduler and completes via timeout.
 */
public class ThreadSleepTest extends StepApiTestSupport
{
    private static Simulator instrumentedSimulator(long seed)
    {
        Simulator sim = new Simulator(seed, "org/apache/cassandra/simulator/test/");
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    @Test
    void threadSleep_yieldsToWorkerDuringSleep()
    {
        try (Simulator sim = instrumentedSimulator(42L);
             Session session = sim.byStep((SerializableRunnable) () ->
        {
            var done = CassandraCountDownLatch.newCountDownLatch(2);

            new Thread(() -> {
                try { Thread.sleep(1_000L); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                done.decrement();
            }, "sleeper").start();

            new Thread(() -> {
                SharedTestState.eventCount.incrementAndGet();
                done.decrement();
            }, "worker").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }))
        {
            session.enableDebug();
            assertEquals(0, SharedTestState.eventCount.get(), "nothing has run yet");

            assertTrue(session.stepUntil(ObservableAction.Kind.SLEEP_CAPTURED).isPresent());
            assertEquals(0, SharedTestState.eventCount.get(), "sleeper sleeping, worker not yet run");

            assertTrue(session.stepThrough(1));
            assertEquals(1, SharedTestState.eventCount.get(), "worker ran while sleeper was sleeping");

            assertTrue(session.stepUntil(ObservableAction.Kind.TIMEOUT_FIRED).isPresent());
        }
    }
}
