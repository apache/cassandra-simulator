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
import org.apache.cassandra.simulator.systems.InstrumentedCassandraCountDownLatch;
import org.apache.cassandra.simulator.test.step.StepApiTestSupport;
import org.apache.cassandra.utils.concurrent.CassandraCountDownLatch;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies {@link InstrumentedCassandraCountDownLatch} as a pluggable Cassandra
 * {@link CassandraCountDownLatch} inside the simulator.
 */
public class InstrumentedCassandraCountDownLatchTest extends StepApiTestSupport
{
    private static Simulator instrumentedSimulator(long seed, float monitorDelayChance)
    {
        Simulator sim = new Simulator(seed, monitorDelayChance, "org/apache/cassandra/simulator/test/");
        sim.intercept(CassandraCountDownLatch.class, InstrumentedCassandraCountDownLatch.class);
        return sim;
    }

    @Test
    void await_blocksUntilDecrement()
    {
        try (Simulator sim = instrumentedSimulator(42L, 1.0f);
             Session session = sim.byStep((SerializableRunnable) () -> {
                 var latch = CassandraCountDownLatch.newCountDownLatch(1);

                 new Thread(() -> {
                     SharedTestState.parkCount.incrementAndGet();
                     try { latch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                     SharedTestState.eventCount.incrementAndGet();
                 }, "A").start();

                 new Thread(() -> {
                     SharedTestState.threadRan.incrementAndGet();
                     latch.decrement();
                 }, "B").start();
             }).enableDebug())
        {
            assertEquals(0, SharedTestState.parkCount.get());
            assertEquals(0, SharedTestState.threadRan.get());
            assertEquals(0, SharedTestState.eventCount.get());

            ObservableAction await = session.stepUntil(InstrumentedCassandraCountDownLatch.AWAIT).orElseThrow();
            assertTrue(await.threadName().contains("A"));
            assertEquals("1", await.detail());
            assertEquals(1, SharedTestState.parkCount.get());
            assertEquals(0, SharedTestState.threadRan.get());
            assertEquals(0, SharedTestState.eventCount.get());

            ObservableAction decrement = session.stepUntil(InstrumentedCassandraCountDownLatch.DECREMENT).orElseThrow();
            assertTrue(decrement.threadName().contains("B"));
            assertEquals("1", decrement.detail());
            assertEquals(1, SharedTestState.threadRan.get());
            assertEquals(0, SharedTestState.eventCount.get());

            session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).orElseThrow();
            assertEquals(1, SharedTestState.eventCount.get());
            assertFalse(session.hasNext());
        }
    }

    @Test
    void await_requiresAllDecrements()
    {
        try (Simulator sim = instrumentedSimulator(42L, 1.0f);
             Session session = sim.byStep((SerializableRunnable) () -> {
                 int count = 3;
                 var latch = CassandraCountDownLatch.newCountDownLatch(count);

                 new Thread(() -> {
                     try { latch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                     SharedTestState.unparkCount.set(latch.count());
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
            assertTrue(await.threadName().contains("waiter"));
            assertEquals("3", await.detail());
            assertEquals(0, SharedTestState.eventCount.get());

            for (int remaining = 3; remaining > 0; remaining--)
            {
                ObservableAction decrement = session.stepUntil(InstrumentedCassandraCountDownLatch.DECREMENT).orElseThrow();
                assertEquals(Integer.toString(remaining), decrement.detail());
                assertEquals(4 - remaining, SharedTestState.threadRan.get());
                assertEquals(0, SharedTestState.eventCount.get());
            }

            session.stepUntil(ObservableAction.Kind.WAKEUP_FIRED).orElseThrow();
            assertEquals(1, SharedTestState.eventCount.get());
            assertEquals(0, SharedTestState.unparkCount.get());
            assertFalse(session.hasNext());
        }
    }

    @Test
    void await_doesNotBlockWhenCountIsZero()
    {
        try (Simulator sim = instrumentedSimulator(42L, 1.0f);
             Session session = sim.byStep((SerializableRunnable) () -> {
                 var latch = CassandraCountDownLatch.newCountDownLatch(0);

                 new Thread(() -> {
                     SharedTestState.threadRan.incrementAndGet();
                     try { latch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                     SharedTestState.unparkCount.set(latch.count());
                     SharedTestState.eventCount.incrementAndGet();
                 }, "A").start();
             }).enableDebug())
        {
            assertEquals(0, SharedTestState.threadRan.get());
            assertEquals(0, SharedTestState.eventCount.get());

            ObservableAction await = session.stepUntil(InstrumentedCassandraCountDownLatch.AWAIT).orElseThrow();
            assertTrue(await.threadName().contains("A"));
            assertEquals("0", await.detail());
            assertEquals(1, SharedTestState.threadRan.get());
            assertEquals(1, SharedTestState.eventCount.get());
            assertEquals(0, SharedTestState.unparkCount.get());
            assertFalse(session.hasNext());
        }
    }
}
