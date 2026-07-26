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
import org.apache.cassandra.simulator.systems.InterceptingAwaitable;
import org.apache.cassandra.simulator.systems.InstrumentedCassandraCountDownLatch;
import org.apache.cassandra.simulator.systems.InstrumentedSemaphore;
import org.apache.cassandra.simulator.systems.InstrumentedWaitQueue;
import org.apache.cassandra.simulator.utils.concurrent.Condition;
import org.apache.cassandra.simulator.test.step.StepApiTestSupport;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.apache.cassandra.utils.concurrent.Semaphore;
import org.apache.cassandra.utils.concurrent.WaitQueue;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that each Cassandra concurrency primitive registration creates an
 * observable scheduling gate.
 */
public class PluggablePrimitiveIntegrationTest extends StepApiTestSupport
{
    private static Simulator newSim()
    {
        Simulator sim = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/");
        sim.intercept(WaitQueue.class, InstrumentedWaitQueue.class);
        sim.intercept(Condition.class, InterceptingAwaitable.InterceptingCondition.class);
        sim.intercept(Semaphore.class, "newSemaphore", n -> new InstrumentedSemaphore(n, false));
        sim.intercept(Semaphore.class, "newFairSemaphore", n -> new InstrumentedSemaphore(n, true));
        return sim;
    }

    private static Simulator newSimWithInstrumentedCassandraCountDownLatch()
    {
        Simulator sim = newSim();
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    @Test
    void cassandraWaitQueue_signalWakesRegisteredWaiter()
    {
        assertSingleWakeup(true, (SerializableRunnable) () -> {
            WaitQueue queue = WaitQueue.newWaitQueue();
            new Thread(() -> {
                WaitQueue.Signal signal = queue.register();
                SharedTestState.parkCount.incrementAndGet();
                try { signal.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                SharedTestState.eventCount.incrementAndGet();
            }, "A").start();
            new Thread(() -> {
                SharedTestState.threadRan.incrementAndGet();
                queue.signal();
            }, "B").start();
        });
    }

    @Test
    void cassandraCountDownLatch_awaitBlocksUntilDecrement()
    {
        assertSingleWakeup(true, (SerializableRunnable) () -> {
            CassandraCountDownLatch latch = CassandraCountDownLatch.newCountDownLatch(1);
            new Thread(() -> {
                SharedTestState.parkCount.incrementAndGet();
                try { latch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                SharedTestState.eventCount.incrementAndGet();
            }, "A").start();
            new Thread(() -> {
                SharedTestState.threadRan.incrementAndGet();
                latch.decrement();
            }, "B").start();
        });
    }

    @Test
    void cassandraCondition_signalWakesAwaiter()
    {
        assertSingleWakeup((SerializableRunnable) () -> {
            Condition condition = Condition.newOneTimeCondition();
            new Thread(() -> {
                SharedTestState.parkCount.incrementAndGet();
                try { condition.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                SharedTestState.eventCount.incrementAndGet();
            }, "A").start();
            new Thread(() -> {
                SharedTestState.threadRan.incrementAndGet();
                condition.signal();
            }, "B").start();
        });
    }

    @Test
    void cassandraSemaphore_acquireBlocksWhenExhausted()
    {
        assertSingleWakeup((SerializableRunnable) () -> {
            Semaphore semaphore = Semaphore.newSemaphore(0);
            new Thread(() -> {
                SharedTestState.parkCount.incrementAndGet();
                semaphore.acquireThrowUncheckedOnInterrupt(1);
                SharedTestState.eventCount.incrementAndGet();
            }, "A").start();
            new Thread(() -> {
                SharedTestState.threadRan.incrementAndGet();
                semaphore.release(1);
            }, "B").start();
        });
    }

    @Test
    void cassandraFairSemaphore_acquireBlocksWhenExhausted()
    {
        assertSingleWakeup((SerializableRunnable) () -> {
            Semaphore semaphore = Semaphore.newFairSemaphore(0);
            new Thread(() -> {
                SharedTestState.parkCount.incrementAndGet();
                semaphore.acquireThrowUncheckedOnInterrupt(1);
                SharedTestState.eventCount.incrementAndGet();
            }, "A").start();
            new Thread(() -> {
                SharedTestState.threadRan.incrementAndGet();
                semaphore.release(1);
            }, "B").start();
        });
    }

    @Test
    void cassandraCountDownLatch_multipleDecrementsAllRequired()
    {
        try (Simulator sim = newSimWithInstrumentedCassandraCountDownLatch();
             Session session = sim.byStep((SerializableRunnable) () -> {
                 int count = 3;
                 CassandraCountDownLatch latch = CassandraCountDownLatch.newCountDownLatch(count);
                 new Thread(() -> {
                     try { latch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                     SharedTestState.eventCount.incrementAndGet();
                 }, "waiter").start();
                 for (int i = 0; i < count; i++)
                 {
                     new Thread(() -> {
                         SharedTestState.threadRan.incrementAndGet();
                         latch.decrement();
                     }, "decrementer-" + i).start();
                 }
             }).enableDebug())
        {
            ObservableAction await = session.stepUntil(InstrumentedCassandraCountDownLatch.AWAIT).orElseThrow();
            assertEquals("3", await.detail());

            for (int remaining = 3; remaining > 0; remaining--)
            {
                ObservableAction decrement = session.stepUntil(InstrumentedCassandraCountDownLatch.DECREMENT).orElseThrow();
                assertEquals(Integer.toString(remaining), decrement.detail());
                assertEquals(0, SharedTestState.eventCount.get(), "waiter resumed before count reached zero");
            }
            assertEquals(3, SharedTestState.threadRan.get());

            session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).orElseThrow();
            assertEquals(1, SharedTestState.eventCount.get());
            assertFalse(session.hasNext());
        }
    }

    private static void assertSingleWakeup(SerializableRunnable runnable)
    {
        assertSingleWakeup(false, runnable);
    }

    private static void assertSingleWakeup(boolean instrumentCassandraCountDownLatch, SerializableRunnable runnable)
    {
        try (Simulator sim = instrumentCassandraCountDownLatch ? newSimWithInstrumentedCassandraCountDownLatch() : newSim();
             Session session = sim.byStep(runnable).enableDebug())
        {
            assertEquals(0, SharedTestState.parkCount.get());
            assertEquals(0, SharedTestState.threadRan.get());
            assertEquals(0, SharedTestState.eventCount.get());

            assertTrue(session.stepThrough(1));
            assertEquals(0, SharedTestState.parkCount.get(), "threads are queued but have not run");

            assertTrue(session.stepThrough(1));
            assertEquals(1, SharedTestState.parkCount.get(), "A reached the blocking primitive");
            assertEquals(0, SharedTestState.threadRan.get(), "B has not run");
            assertEquals(0, SharedTestState.eventCount.get(), "A is suspended");

            assertTrue(session.stepThrough(1));
            assertEquals(1, SharedTestState.threadRan.get(), "B performed the release");
            assertEquals(0, SharedTestState.eventCount.get(), "A remains suspended before wakeup delivery");

            assertTrue(session.stepThrough(1));
            assertEquals(1, SharedTestState.eventCount.get(), "A resumed after B's release");
            assertFalse(session.hasNext());
        }
    }
}
