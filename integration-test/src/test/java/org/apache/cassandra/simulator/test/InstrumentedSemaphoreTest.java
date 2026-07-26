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

package org.apache.cassandra.simulator.test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.context.SharedTestState;
import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.step.Session;
import org.apache.cassandra.simulator.systems.InstrumentedSemaphore;
import org.apache.cassandra.simulator.test.step.StepApiTestSupport;
import org.apache.cassandra.utils.concurrent.Semaphore;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies both semaphore factories and the permit-count scheduling gate.
 */
public class InstrumentedSemaphoreTest extends StepApiTestSupport
{
    private static Simulator simulator()
    {
        Simulator sim = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/");
        sim.intercept(Semaphore.class, "newSemaphore", n -> new InstrumentedSemaphore(n, false));
        sim.intercept(Semaphore.class, "newFairSemaphore", n -> new InstrumentedSemaphore(n, true));
        return sim;
    }

    @Test
    void nonFair_acquireBlocksWhenExhausted()
    {
        assertAcquireWaitsForRelease(false, 0, 1);
    }

    @Test
    void fair_acquireBlocksWhenExhausted()
    {
        assertAcquireWaitsForRelease(true, 0, 1);
    }

    @Test
    void multiplePermits_acquireWaitsForSufficientPermits()
    {
        assertAcquireWaitsForRelease(false, 1, 2);
    }

    private static void assertAcquireWaitsForRelease(boolean fair, int initialPermits, int acquiredPermits)
    {
        try (Simulator sim = simulator();
             Session session = sim.byStep((SerializableRunnable) () -> {
                 Semaphore semaphore = fair
                                       ? Semaphore.newFairSemaphore(initialPermits)
                                       : Semaphore.newSemaphore(initialPermits);

                 new Thread(() -> {
                     SharedTestState.parkCount.incrementAndGet();
                     semaphore.acquireThrowUncheckedOnInterrupt(acquiredPermits);
                     SharedTestState.eventCount.incrementAndGet();
                     semaphore.release(acquiredPermits);
                 }, "acquirer").start();

                 new Thread(() -> {
                     SharedTestState.threadRan.incrementAndGet();
                     semaphore.release(1);
                 }, "releaser").start();
             }).enableDebug())
        {
            assertEquals(0, SharedTestState.parkCount.get());
            assertEquals(0, SharedTestState.threadRan.get());
            assertEquals(0, SharedTestState.eventCount.get());

            ObservableAction acquire = session.stepUntil(InstrumentedSemaphore.ACQUIRE).orElseThrow();
            assertTrue(acquire.threadName().contains("acquirer"));
            assertEquals(Integer.toString(acquiredPermits), acquire.detail());
            assertEquals(1, SharedTestState.parkCount.get(), "acquirer attempted the exhausted semaphore");
            assertEquals(0, SharedTestState.threadRan.get(), "releaser has not run");
            assertEquals(0, SharedTestState.eventCount.get(), "acquirer is suspended");

            ObservableAction release = session.stepUntil(InstrumentedSemaphore.RELEASE).orElseThrow();
            assertTrue(release.threadName().contains("releaser"));
            assertEquals("1", release.detail());
            assertEquals(1, SharedTestState.threadRan.get(), "releaser supplied the missing permit");
            assertEquals(0, SharedTestState.eventCount.get(), "acquirer remains suspended until wakeup delivery");

            ObservableAction fired = session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).orElseThrow();
            assertTrue(fired.targetThreadName().contains("acquirer"));
            assertEquals(1, SharedTestState.eventCount.get(), "acquirer resumed only after release");
            assertFalse(session.hasNext());
        }
    }
}
